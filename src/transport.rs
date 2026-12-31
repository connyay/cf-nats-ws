use crate::error::{NatsError, Result};
use futures::StreamExt;
use futures::channel::mpsc;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use worker::{WebSocket, WebsocketEvent, console_error};

mod outbox;
mod tcp;

use outbox::Outbox;
pub use tcp::TcpTransport;

/// Queued commands are sent once they reach this size, so batching never makes
/// a WebSocket message larger than this unless a single command already is.
const MAX_BATCH_SIZE: usize = 64 * 1024;

/// The connection a client runs over. NATS is a byte stream either way:
/// WebSocket message boundaries carry no meaning.
pub(crate) enum Transport {
    WebSocket(WsTransport),
    Tcp(TcpTransport),
}

impl Transport {
    pub fn send(&self, data: &[u8]) -> Result<()> {
        match self {
            Self::WebSocket(ws) => ws.send(data),
            Self::Tcp(tcp) => tcp.send(data),
        }
    }

    pub async fn next_message(&self) -> Result<Option<Vec<u8>>> {
        match self {
            Self::WebSocket(ws) => ws.next_message().await,
            Self::Tcp(tcp) => tcp.next_message().await,
        }
    }

    pub fn close(&self) -> Result<()> {
        match self {
            Self::WebSocket(ws) => ws.close(),
            Self::Tcp(tcp) => tcp.close(),
        }
    }

    pub fn is_closed(&self) -> bool {
        match self {
            Self::WebSocket(ws) => ws.is_closed(),
            Self::Tcp(tcp) => tcp.is_closed(),
        }
    }
}

pub struct WsTransport {
    ws: Arc<WebSocket>,
    receiver: Rc<RefCell<mpsc::UnboundedReceiver<Vec<u8>>>>,
    outbox: Rc<Outbox>,
}

impl WsTransport {
    pub async fn connect(url: &str) -> Result<Self> {
        debug_log!("WsTransport: Connecting to {}", url);
        let parsed_url = url
            .parse()
            .map_err(|_| NatsError::Connection(format!("Invalid URL: {url}")))?;

        let ws = WebSocket::connect(parsed_url)
            .await
            .map_err(|e| NatsError::WebSocket(format!("Failed to connect: {e}")))?;

        Self::from_websocket(ws)
    }

    /// Build a NATS transport around an already-connected Workers WebSocket.
    ///
    /// This is useful when the connection must be established through a
    /// binding (for example, a Workers VPC Service) instead of the global
    /// WebSocket constructor.
    ///
    /// The socket must not have been accepted yet and its `events()` stream
    /// must not have been taken — `accept()` is called internally, and fails
    /// on a socket the caller already accepted.
    pub fn from_websocket(ws: WebSocket) -> Result<Self> {
        // Clone for the event handler BEFORE accepting
        let ws_events = ws.clone();
        let ws = Arc::new(ws);

        // Create a channel for messages
        let (tx, rx) = mpsc::unbounded();

        let outbox = Rc::new(Outbox::default());
        let outbox_events = outbox.clone();

        // Set up event handler BEFORE accepting connection
        worker::wasm_bindgen_futures::spawn_local(async move {
            debug_log!("WsTransport: Setting up event handler");
            let mut events = match ws_events.events() {
                Ok(e) => e,
                Err(e) => {
                    console_error!("WsTransport: Failed to get event stream: {:?}", e);
                    return;
                }
            };

            debug_log!("WsTransport: Event handler ready, listening for events");
            while let Some(event) = events.next().await {
                match event {
                    Ok(WebsocketEvent::Message(msg)) => match message_data(&msg).await {
                        Ok(Some(data)) => {
                            debug_log!("WsTransport: Received {} bytes", data.len());
                            if tx.unbounded_send(data).is_err() {
                                console_error!("WsTransport: Failed to send message to channel");
                                break;
                            }
                        }
                        Ok(None) => {}
                        Err(e) => {
                            console_error!("WsTransport: Failed to read message: {:?}", e);
                            break;
                        }
                    },
                    Ok(WebsocketEvent::Close(e)) => {
                        if outbox_events.is_closed() {
                            debug_log!("WsTransport: WebSocket closed: {:?}", e);
                        } else {
                            console_error!("WsTransport: WebSocket closed: {:?}", e);
                        }
                        break;
                    }
                    Err(e) => {
                        console_error!("WsTransport: Event error: {:?}", e);
                        break;
                    }
                }
            }
            outbox_events.fail("connection closed by server");
            debug_log!("WsTransport: Event handler exiting");
        });

        // Deliver messages as ArrayBuffer. Compatibility dates from 2026-03-17
        // default to Blob, which takes an extra async read per message.
        let raw: &web_sys::WebSocket = (*ws).as_ref();
        raw.set_binary_type(web_sys::BinaryType::Arraybuffer);

        // NOW accept the connection
        ws.accept()
            .map_err(|e| NatsError::WebSocket(format!("Failed to accept connection: {e}")))?;
        debug_log!("WsTransport: Connection accepted");

        worker::wasm_bindgen_futures::spawn_local(write_loop(ws.clone(), outbox.clone()));

        Ok(Self {
            ws,
            receiver: Rc::new(RefCell::new(rx)),
            outbox,
        })
    }

    /// Queue bytes for the writer task. Everything queued before the task next
    /// runs goes out together.
    pub fn send(&self, data: &[u8]) -> Result<()> {
        debug_log!("WsTransport: Sending {} bytes", data.len());
        if self.outbox.len() + data.len() > MAX_BATCH_SIZE {
            send_batch(&self.ws, &self.outbox.take())?;
        }
        self.outbox.push(data)
    }

    #[allow(clippy::await_holding_refcell_ref)]
    pub async fn next_message(&self) -> Result<Option<Vec<u8>>> {
        // In WASM, we're single-threaded, so RefCell is safe
        let mut receiver = self.receiver.borrow_mut();
        let msg = receiver.next().await;
        if let Some(_data) = &msg {
            debug_log!("WsTransport: next_message returning {} bytes", _data.len());
        }
        Ok(msg)
    }

    pub fn close(&self) -> Result<()> {
        if self.is_closed() {
            return Ok(());
        }
        debug_log!("WsTransport: Closing WebSocket");
        // Don't leave this to the writer task: messages can't follow the close.
        let unsent = send_batch(&self.ws, &self.outbox.take());
        self.outbox.close();
        self.ws
            .close::<String>(None, None)
            .map_err(|e| NatsError::WebSocket(format!("Close failed: {e}")))?;
        unsent
    }

    /// Whether close() has been called locally. A close initiated by the
    /// server is not reflected here.
    pub fn is_closed(&self) -> bool {
        self.outbox.is_closed()
    }
}

impl Drop for WsTransport {
    fn drop(&mut self) {
        // Close the socket so the event-handler task exits instead of
        // keeping the WebSocket (and the Worker invocation) alive.
        let _ = self.close();
    }
}

async fn write_loop(ws: Arc<WebSocket>, outbox: Rc<Outbox>) {
    while let Some(batch) = outbox.next_batch().await {
        if let Err(e) = send_batch(&ws, &batch) {
            console_error!("WsTransport: {}", e);
            outbox.fail(&e.to_string());
        }
    }
}

fn send_batch(ws: &WebSocket, batch: &[u8]) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    ws.send_with_bytes(batch)
        .map_err(|e| NatsError::WebSocket(format!("Send failed: {e}")))
}

async fn message_data(msg: &worker::MessageEvent) -> Result<Option<Vec<u8>>> {
    let value = msg.as_ref().data();

    if value.is_instance_of::<js_sys::ArrayBuffer>() {
        return Ok(Some(js_sys::Uint8Array::new(&value).to_vec()));
    }

    if let Some(text) = value.as_string() {
        return Ok(Some(text.into_bytes()));
    }

    if value.is_instance_of::<web_sys::Blob>() {
        let blob: web_sys::Blob = value.unchecked_into();
        let buffer = JsFuture::from(blob.array_buffer())
            .await
            .map_err(|e| NatsError::WebSocket(format!("Failed to read Blob: {e:?}")))?;
        return Ok(Some(js_sys::Uint8Array::new(&buffer).to_vec()));
    }

    Ok(None)
}
