//! Observe byte counts and timestamps below TLS without copying any data.
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};

pub(super) struct Wire {
    inner: TcpStream,
    written: u64,
    first_read: Option<Instant>,
}

impl Wire {
    pub(super) fn new(inner: TcpStream) -> Self {
        Self {
            inner,
            written: 0,
            first_read: None,
        }
    }
}
impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let n = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        if buf.filled().len() > n && self.first_read.is_none() {
            self.first_read = Some(Instant::now());
        }
        result
    }
}
impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = result {
            self.written += n as u64;
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[derive(Default)]
pub(super) struct Transfer {
    sent: Option<Instant>,
    bytes: u64,
    send_us: u128,
}
impl super::Socket {
    pub(super) fn begin_write(&self) -> (Instant, u64) {
        (Instant::now(), self.inner.get_ref().get_ref().written)
    }
    pub(super) fn end_write(&mut self, before: (Instant, u64)) {
        use tokio_tungstenite::MaybeTlsStream;
        let wire = match self.inner.get_mut() {
            MaybeTlsStream::Plain(w) => w,
            MaybeTlsStream::NativeTls(t) => t.get_mut().get_mut().get_mut(),
            _ => return,
        };
        let sent = Instant::now();
        wire.first_read = None;
        self.transfer = Transfer {
            sent: Some(sent),
            bytes: wire.written - before.1,
            send_us: sent.duration_since(before.0).as_micros(),
        };
    }
    pub(crate) fn transfer(&self) -> (u64, u128, Option<u128>, bool) {
        let t = &self.transfer;
        let read = self.inner.get_ref().get_ref().first_read;
        let first = read
            .zip(t.sent)
            .map(|(r, s)| r.saturating_duration_since(s).as_micros());
        (t.bytes, t.send_us, first, self.compressed)
    }
}
