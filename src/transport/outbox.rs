use crate::error::{NatsError, Result};
use std::cell::RefCell;
use std::future::poll_fn;
use std::task::{Poll, Waker};

/// Bytes queued by `send()` for a transport's writer task, so that everything
/// sent before the task next runs goes out together.
#[derive(Default)]
pub(super) struct Outbox {
    pending: RefCell<Vec<u8>>,
    state: RefCell<State>,
    writer: RefCell<Option<Waker>>,
}

#[derive(Default)]
enum State {
    #[default]
    Open,
    Closed,
    Failed(String),
}

impl Outbox {
    pub fn push(&self, data: &[u8]) -> Result<()> {
        match &*self.state.borrow() {
            State::Open => {}
            State::Closed => {
                return Err(NatsError::Connection("connection closed".to_string()));
            }
            State::Failed(reason) => return Err(NatsError::Connection(reason.clone())),
        }
        self.pending.borrow_mut().extend_from_slice(data);
        self.wake_writer();
        Ok(())
    }

    /// Stop accepting data. What is already queued is still written.
    pub fn close(&self) {
        self.state.replace(State::Closed);
        self.wake_writer();
    }

    /// Stop accepting data and drop what is queued: the peer is gone.
    pub fn fail(&self, reason: &str) {
        if matches!(*self.state.borrow(), State::Open) {
            self.state.replace(State::Failed(reason.to_string()));
        }
        self.pending.borrow_mut().clear();
        self.wake_writer();
    }

    /// Whether close() has been called.
    pub fn is_closed(&self) -> bool {
        matches!(*self.state.borrow(), State::Closed)
    }

    pub fn len(&self) -> usize {
        self.pending.borrow().len()
    }

    /// Take everything queued so far without waiting.
    pub fn take(&self) -> Vec<u8> {
        self.pending.take()
    }

    fn wake_writer(&self) {
        if let Some(waker) = self.writer.take() {
            waker.wake();
        }
    }

    /// Resolves to everything queued so far, or None once there will be no more.
    pub async fn next_batch(&self) -> Option<Vec<u8>> {
        poll_fn(|cx| {
            let batch = self.take();
            if !batch.is_empty() {
                return Poll::Ready(Some(batch));
            }
            if !matches!(*self.state.borrow(), State::Open) {
                return Poll::Ready(None);
            }
            self.writer.replace(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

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
