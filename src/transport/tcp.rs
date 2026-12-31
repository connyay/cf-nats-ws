use crate::client::{redact_url, wasm_timeout};
use crate::error::{NatsError, Result};
use crate::parser::{Op, Parser};
use crate::types::ServerInfo;
use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, future_to_promise};
use web_sys::{
    ReadableStreamByobReader, ReadableStreamGetReaderOptions, ReadableStreamReadResult,
    ReadableStreamReaderMode, WritableStreamDefaultWriter,
};
use worker::worker_sys::{self, Socket};
use worker::{Url, console_error};

const DEFAULT_PORT: u16 = 4222;
const CONNECT_TIMEOUT_MS: i32 = 5000;
const READ_BUFFER_SIZE: u32 = 64 * 1024;

#[wasm_bindgen(module = "cloudflare:workers")]
extern "C" {
    #[wasm_bindgen(js_name = waitUntil, catch)]
    fn wait_until(promise: &js_sys::Promise) -> std::result::Result<(), JsValue>;
}

pub struct TcpTransport {
    socket: Socket,
    reader: SocketReader,
    /// Bytes consumed while negotiating TLS, replayed by the first
    /// `next_message()` so the client sees INFO as it does over a WebSocket.
    preread: RefCell<Option<Vec<u8>>>,
    outbox: Rc<Outbox>,
    /// Resolves when the writer task exits.
    writer_done: js_sys::Promise,
}

impl TcpTransport {
    /// Connect to a `tcp://` or `tcp+tls://` URL.
    ///
    /// NATS negotiates TLS in-band: the server sends INFO in plaintext and the
    /// client upgrades before sending CONNECT. `tcp://` upgrades if the server
    /// requires it, `tcp+tls://` always upgrades and fails if it can't.
    pub async fn connect(url: &str) -> Result<Self> {
        debug_log!("TcpTransport: Connecting to {}", redact_url(url));
        let endpoint = Endpoint::parse(url)?;
        let options = js_sys::Object::new();
        js_sys::Reflect::set(&options, &"secureTransport".into(), &"starttls".into())
            .map_err(|e| js_error("Failed to connect", e))?;
        let mut socket = worker_sys::connect(endpoint.address.into(), options.into())
            .map_err(|e| js_error("Failed to connect", e))?;

        let negotiated = wasm_timeout(
            CONNECT_TIMEOUT_MS,
            std::pin::pin!(negotiate(&mut socket, endpoint.tls)),
        )
        .await
        .unwrap_or_else(|_| Err(NatsError::Connection("timed out connecting".to_string())));
        match negotiated {
            Ok(received) => {
                let transport = Self::from_socket(socket)?;
                transport.preread.replace(Some(received));
                Ok(transport)
            }
            Err(e) => {
                let _ = socket.close();
                Err(e)
            }
        }
    }

    /// Build a NATS transport around an already-connected Workers TCP socket.
    ///
    /// The socket is used as-is and never upgraded to TLS. Use this for
    /// sockets obtained from a binding, or for servers with `handshake_first`
    /// enabled (connect with `secureTransport: "on"`).
    ///
    /// This takes the raw `worker_sys` socket because `worker::Socket` does not
    /// expose its streams, and reads through it are limited to 4KB at a time.
    pub fn from_socket(socket: Socket) -> Result<Self> {
        let reader = SocketReader::new(&socket)?;
        let writer = socket
            .writable()
            .and_then(|writable| writable.get_writer())
            .map_err(|e| js_error("Failed to open socket for writing", e))?;

        let outbox = Rc::new(Outbox::default());
        let writing = write_loop(writer, outbox.clone());
        let writer_done = future_to_promise(std::panic::AssertUnwindSafe(async {
            writing.await;
            Ok(JsValue::UNDEFINED)
        }));
        Ok(Self {
            socket,
            reader,
            preread: RefCell::new(None),
            outbox,
            writer_done,
        })
    }

    /// Queue bytes for the writer task. Everything queued before the task next
    /// runs goes out in a single write.
    pub fn send(&self, data: &[u8]) -> Result<()> {
        debug_log!("TcpTransport: Sending {} bytes", data.len());
        self.outbox.push(data)
    }

    pub async fn next_message(&self) -> Result<Option<Vec<u8>>> {
        if let Some(data) = self.preread.take() {
            return Ok(Some(data));
        }
        match self.reader.read().await {
            Ok(Some(data)) => {
                debug_log!("TcpTransport: Received {} bytes", data.len());
                Ok(Some(data))
            }
            Ok(None) => {
                self.outbox.fail("connection closed by server");
                Ok(None)
            }
            Err(_) if self.is_closed() => Ok(None),
            Err(e) => {
                self.outbox.fail(&e.to_string());
                Err(e)
            }
        }
    }

    /// Close the connection once everything already queued has been written.
    pub fn close(&self) -> Result<()> {
        if self.is_closed() {
            return Ok(());
        }
        self.outbox.close();
        // The runtime cancels in-flight socket writes once the Worker responds,
        // which would drop publishes that were never flushed.
        if let Err(_e) = wait_until(&self.writer_done) {
            debug_log!("TcpTransport: waitUntil failed: {:?}", _e);
        }
        Ok(())
    }

    /// Whether close() has been called locally. A close initiated by the
    /// server is not reflected here.
    pub fn is_closed(&self) -> bool {
        matches!(*self.outbox.state.borrow(), OutboxState::Closed)
    }
}

impl Drop for TcpTransport {
    fn drop(&mut self) {
        // The message processor holds the transport until the connection ends,
        // so by now nothing is left to deliver.
        let _ = self.close();
        let _ = self.socket.close();
    }
}

/// Reads with a caller-supplied buffer. The runtime caps reads without one at
/// 4KB, which makes large transfers several times slower.
struct SocketReader {
    reader: ReadableStreamByobReader,
    /// Handed to the runtime for each read and returned with the result.
    buffer: RefCell<Option<js_sys::ArrayBuffer>>,
}

impl SocketReader {
    fn new(socket: &Socket) -> Result<Self> {
        let readable = socket
            .readable()
            .map_err(|e| js_error("Failed to open socket for reading", e))?;
        if readable.locked() {
            return Err(NatsError::InvalidState(
                "socket is already being read".to_string(),
            ));
        }
        let options = ReadableStreamGetReaderOptions::new();
        options.set_mode(ReadableStreamReaderMode::Byob);
        Ok(Self {
            reader: readable.get_reader_with_options(&options).unchecked_into(),
            buffer: RefCell::new(None),
        })
    }

    /// Resolves to the next bytes received, or None at end of stream.
    async fn read(&self) -> Result<Option<Vec<u8>>> {
        let buffer = self
            .buffer
            .take()
            .unwrap_or_else(|| js_sys::ArrayBuffer::new(READ_BUFFER_SIZE));
        let view = js_sys::Uint8Array::new(&buffer);
        let result: ReadableStreamReadResult =
            JsFuture::from(self.reader.read_with_array_buffer_view(&view))
                .await
                .map_err(|e| js_error("Read failed", e))?
                .unchecked_into();
        if result.get_done() == Some(true) {
            return Ok(None);
        }
        let filled: js_sys::Uint8Array = result.get_value().unchecked_into();
        let data = filled.to_vec();
        self.buffer.replace(Some(filled.buffer()));
        Ok(Some(data))
    }
}

async fn write_loop(writer: WritableStreamDefaultWriter, outbox: Rc<Outbox>) {
    while let Some(batch) = outbox.next_batch().await {
        let chunk = js_sys::Uint8Array::from(batch.as_slice());
        if let Err(e) = JsFuture::from(writer.write_with_chunk(&chunk)).await {
            let e = js_error("Write failed", e);
            console_error!("TcpTransport: {}", e);
            outbox.fail(&e.to_string());
            return;
        }
    }
    // Sends FIN. The server closes its side in response, which ends the read
    // the message processor is parked on. Closing the whole socket here could
    // reset the connection before the server has read everything.
    let _ = JsFuture::from(writer.close()).await;
    debug_log!("TcpTransport: Writer exiting");
}

fn js_error(context: &str, error: JsValue) -> NatsError {
    NatsError::Connection(format!("{context}: {}", worker::Error::from(error)))
}

/// Wait for the socket to open, then for INFO, then for TLS if it is needed.
/// Returns the bytes received, which start with INFO.
async fn negotiate(socket: &mut Socket, tls: TlsPolicy) -> Result<Vec<u8>> {
    opened(socket)
        .await
        .map_err(|e| js_error("Failed to connect", e))?;

    let reader = SocketReader::new(socket)?;
    let mut received = Vec::new();
    let info_len = loop {
        if let Some(pos) = received.windows(2).position(|w| w == b"\r\n") {
            break pos + 2;
        }
        let data = reader.read().await?.ok_or_else(|| {
            NatsError::Connection("connection closed before INFO received".to_string())
        })?;
        received.extend_from_slice(&data);
    };
    reader.reader.release_lock();

    if tls.should_upgrade(&parse_info(&received[..info_len])?)? {
        debug_log!("TcpTransport: Upgrading to TLS");
        // Anything after INFO arrived unauthenticated and must not be
        // mistaken for data received over TLS.
        received.truncate(info_len);
        *socket = socket
            .start_tls()
            .map_err(|e| js_error("TLS handshake failed", e))?;
        opened(socket)
            .await
            .map_err(|e| js_error("TLS handshake failed", e))?;
    }
    Ok(received)
}

async fn opened(socket: &Socket) -> std::result::Result<JsValue, JsValue> {
    JsFuture::from(socket.opened()?).await
}

/// Bytes waiting for the writer task. Lets `send()` stay synchronous while
/// socket writes are not.
#[derive(Default)]
struct Outbox {
    pending: RefCell<Vec<u8>>,
    state: RefCell<OutboxState>,
    writer: RefCell<Option<Waker>>,
}

#[derive(Default)]
enum OutboxState {
    #[default]
    Open,
    Closed,
    Failed(String),
}

impl Outbox {
    fn push(&self, data: &[u8]) -> Result<()> {
        match &*self.state.borrow() {
            OutboxState::Open => {}
            OutboxState::Closed => {
                return Err(NatsError::Connection("connection closed".to_string()));
            }
            OutboxState::Failed(reason) => return Err(NatsError::Connection(reason.clone())),
        }
        self.pending.borrow_mut().extend_from_slice(data);
        self.wake_writer();
        Ok(())
    }

    /// Stop accepting data. What is already queued is still written.
    fn close(&self) {
        self.state.replace(OutboxState::Closed);
        self.wake_writer();
    }

    /// Stop accepting data and drop what is queued: the peer is gone.
    fn fail(&self, reason: &str) {
        if matches!(*self.state.borrow(), OutboxState::Open) {
            self.state.replace(OutboxState::Failed(reason.to_string()));
        }
        self.pending.borrow_mut().clear();
        self.wake_writer();
    }

    fn wake_writer(&self) {
        if let Some(waker) = self.writer.take() {
            waker.wake();
        }
    }

    /// Resolves to everything queued so far, or None once there will be no more.
    async fn next_batch(&self) -> Option<Vec<u8>> {
        poll_fn(|cx| {
            let batch = self.pending.take();
            if !batch.is_empty() {
                return Poll::Ready(Some(batch));
            }
            if !matches!(*self.state.borrow(), OutboxState::Open) {
                return Poll::Ready(None);
            }
            self.writer.replace(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum TlsPolicy {
    IfRequired,
    Always,
}

impl TlsPolicy {
    fn should_upgrade(self, info: &ServerInfo) -> Result<bool> {
        let required = info.tls_required == Some(true);
        let offered = required || info.tls_available == Some(true);
        match self {
            Self::IfRequired => Ok(required),
            Self::Always if offered => Ok(true),
            Self::Always => Err(NatsError::Connection(
                "server does not offer TLS; use tcp:// to connect in plaintext".to_string(),
            )),
        }
    }
}

#[derive(Debug, PartialEq)]
struct Endpoint {
    /// `host:port`
    address: String,
    tls: TlsPolicy,
}

impl Endpoint {
    fn parse(url: &str) -> Result<Self> {
        let invalid =
            |why: &str| NatsError::Connection(format!("Invalid URL {}: {why}", redact_url(url)));

        let parsed = Url::parse(url).map_err(|e| invalid(&e.to_string()))?;
        let tls = match parsed.scheme() {
            "tcp" => TlsPolicy::IfRequired,
            "tcp+tls" => TlsPolicy::Always,
            _ => return Err(invalid("expected tcp:// or tcp+tls://")),
        };
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(invalid("pass credentials in ClientOptions, not the URL"));
        }
        let host = parsed
            .host_str()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| invalid("missing host"))?;

        Ok(Self {
            address: format!("{host}:{}", parsed.port().unwrap_or(DEFAULT_PORT)),
            tls,
        })
    }
}

fn parse_info(line: &[u8]) -> Result<ServerInfo> {
    match Parser::new().parse(line)?.into_iter().next() {
        Some(Op::Info(json)) => Ok(ServerInfo::from_json(&json)?),
        Some(Op::Err(e)) => Err(NatsError::Server(e)),
        op => Err(NatsError::Protocol(format!("expected INFO, got {op:?}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    fn info(tls: &str) -> ServerInfo {
        let line = format!(
            "INFO {{\"server_id\":\"id\",\"version\":\"2.14.0\",\"host\":\"0.0.0.0\",\
             \"port\":4222,\"max_payload\":1048576,\"proto\":1{tls}}}\r\n"
        );
        parse_info(line.as_bytes()).unwrap()
    }

    #[test]
    fn test_endpoint_parse() {
        let endpoint = Endpoint::parse("tcp://nats.example.com:4333").unwrap();
        assert_eq!(endpoint.address, "nats.example.com:4333");
        assert_eq!(endpoint.tls, TlsPolicy::IfRequired);

        let endpoint = Endpoint::parse("tcp+tls://nats.example.com").unwrap();
        assert_eq!(endpoint.address, "nats.example.com:4222");
        assert_eq!(endpoint.tls, TlsPolicy::Always);

        let endpoint = Endpoint::parse("tcp://[::1]").unwrap();
        assert_eq!(endpoint.address, "[::1]:4222");
    }

    #[test]
    fn test_endpoint_rejects_invalid() {
        for url in ["wss://host", "tcp://", "tcp://:4222", "tcp://host:99999"] {
            assert!(Endpoint::parse(url).is_err(), "{url} should be rejected");
        }
    }

    #[test]
    fn test_endpoint_rejects_credentials_without_echoing_them() {
        let err = Endpoint::parse("tcp://user:hunter2@host").unwrap_err();
        assert!(err.to_string().contains("ClientOptions"));
        assert!(!err.to_string().contains("hunter2"));
    }

    #[test]
    fn test_tls_policy() {
        let plain = info("");
        let available = info(",\"tls_available\":true");
        let required = info(",\"tls_required\":true");

        assert!(!TlsPolicy::IfRequired.should_upgrade(&plain).unwrap());
        assert!(!TlsPolicy::IfRequired.should_upgrade(&available).unwrap());
        assert!(TlsPolicy::IfRequired.should_upgrade(&required).unwrap());

        assert!(TlsPolicy::Always.should_upgrade(&plain).is_err());
        assert!(TlsPolicy::Always.should_upgrade(&available).unwrap());
        assert!(TlsPolicy::Always.should_upgrade(&required).unwrap());
    }

    #[test]
    fn test_parse_info_rejects_other_ops() {
        assert!(matches!(
            parse_info(b"-ERR 'maximum connections exceeded'\r\n"),
            Err(NatsError::Server(_))
        ));
        assert!(matches!(
            parse_info(b"PING\r\n"),
            Err(NatsError::Protocol(_))
        ));
        assert!(matches!(
            parse_info(b"HTTP/1.1 400 Bad Request\r\n"),
            Err(NatsError::Parse(_))
        ));
    }

    #[test]
    fn test_outbox_coalesces_sends() {
        let outbox = Outbox::default();
        assert!(outbox.next_batch().now_or_never().is_none());
        outbox.push(b"PUB a 1\r\nx\r\n").unwrap();
        outbox.push(b"PING\r\n").unwrap();
        let batch = outbox.next_batch().now_or_never().unwrap();
        assert_eq!(batch.unwrap(), b"PUB a 1\r\nx\r\nPING\r\n");
        assert!(outbox.next_batch().now_or_never().is_none());
    }

    #[test]
    fn test_outbox_drains_after_close() {
        let outbox = Outbox::default();
        outbox.push(b"PING\r\n").unwrap();
        outbox.close();
        assert!(outbox.push(b"PONG\r\n").is_err());
        let batch = outbox.next_batch().now_or_never().unwrap();
        assert_eq!(batch.unwrap(), b"PING\r\n");
        assert_eq!(outbox.next_batch().now_or_never(), Some(None));
    }

    #[test]
    fn test_outbox_discards_after_failure() {
        let outbox = Outbox::default();
        outbox.push(b"PING\r\n").unwrap();
        outbox.fail("connection closed by server");
        let err = outbox.push(b"PONG\r\n").unwrap_err();
        assert!(err.to_string().contains("connection closed by server"));
        assert_eq!(outbox.next_batch().now_or_never(), Some(None));
    }
}
