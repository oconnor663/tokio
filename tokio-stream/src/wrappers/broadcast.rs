use core::async_iter::{AsyncIterator, PollNext};
use std::collections::VecDeque;
use std::pin::Pin;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::Receiver;

use tokio_util::sync::ReusableBoxFuture;

use std::fmt;
use std::task::{ready, Context, Poll};

/// A wrapper around [`tokio::sync::broadcast::Receiver`] that implements [`Stream`].
///
/// # Example
///
/// ```
/// use tokio::sync::broadcast;
/// use tokio_stream::wrappers::BroadcastStream;
/// use tokio_stream::StreamExt;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), tokio::sync::broadcast::error::SendError<u8>> {
/// let (tx, rx) = broadcast::channel(16);
/// tx.send(10)?;
/// tx.send(20)?;
/// # // prevent the doc test from hanging
/// drop(tx);
///
/// let mut stream = BroadcastStream::new(rx);
/// assert_eq!(stream.next().await, Some(Ok(10)));
/// assert_eq!(stream.next().await, Some(Ok(20)));
/// assert_eq!(stream.next().await, None);
/// # Ok(())
/// # }
/// ```
///
/// [`tokio::sync::broadcast::Receiver`]: struct@tokio::sync::broadcast::Receiver
/// [`Stream`]: trait@futures_core::Stream
#[cfg_attr(docsrs, doc(cfg(feature = "sync")))]
pub struct BroadcastStream<T> {
    inner: ReusableBoxFuture<'static, (Result<T, RecvError>, Receiver<T>)>,
    ready: VecDeque<Result<T, BroadcastStreamRecvError>>,
    done: bool,
}

impl<T> Unpin for BroadcastStream<T> {}

/// An error returned from the inner stream of a [`BroadcastStream`].
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum BroadcastStreamRecvError {
    /// The receiver lagged too far behind. Attempting to receive again will
    /// return the oldest message still retained by the channel.
    ///
    /// Includes the number of skipped messages.
    Lagged(u64),
}

impl fmt::Display for BroadcastStreamRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BroadcastStreamRecvError::Lagged(amt) => write!(f, "channel lagged by {amt}"),
        }
    }
}

impl std::error::Error for BroadcastStreamRecvError {}

async fn make_future<T: Clone>(mut rx: Receiver<T>) -> (Result<T, RecvError>, Receiver<T>) {
    let result = rx.recv().await;
    (result, rx)
}

impl<T: 'static + Clone + Send> BroadcastStream<T> {
    /// Create a new `BroadcastStream`.
    pub fn new(rx: Receiver<T>) -> Self {
        Self {
            inner: ReusableBoxFuture::new(make_future(rx)),
            ready: VecDeque::new(),
            done: false,
        }
    }
}

impl<T: 'static + Clone + Send> AsyncIterator for BroadcastStream<T> {
    type Item = Result<T, BroadcastStreamRecvError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let this = self.get_mut();
        if let Some(item) = this.ready.pop_front() {
            return PollNext::Item(item);
        }

        if this.done {
            return PollNext::Done;
        }

        let (result, rx) = match this.inner.poll(cx) {
            Poll::Ready(value) => value,
            Poll::Pending => return PollNext::Pending,
        };
        match result {
            Ok(item) => {
                this.inner.set(make_future(rx));
                PollNext::Item(Ok(item))
            }
            Err(RecvError::Closed) => {
                this.done = true;
                PollNext::Done
            }
            Err(RecvError::Lagged(n)) => {
                this.inner.set(make_future(rx));
                PollNext::Item(Err(BroadcastStreamRecvError::Lagged(n)))
            }
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(());
        }

        loop {
            let (result, rx) = ready!(this.inner.poll(cx));
            match result {
                Ok(item) => {
                    this.ready.push_back(Ok(item));
                    this.inner.set(make_future(rx));
                }
                Err(RecvError::Closed) => {
                    this.done = true;
                    return Poll::Ready(());
                }
                Err(RecvError::Lagged(n)) => {
                    this.ready.push_back(Err(BroadcastStreamRecvError::Lagged(n)));
                    this.inner.set(make_future(rx));
                }
            }
        }
    }
}

impl<T> fmt::Debug for BroadcastStream<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BroadcastStream").finish()
    }
}

impl<T: 'static + Clone + Send> From<Receiver<T>> for BroadcastStream<T> {
    fn from(recv: Receiver<T>) -> Self {
        Self::new(recv)
    }
}
