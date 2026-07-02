use core::async_iter::{AsyncIterator, PollNext};
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// A `Stream` that wraps the values in an `Option`.
    ///
    /// Whenever the wrapped stream yields an item, this stream yields that item
    /// wrapped in `Some`. When the inner stream ends, then this stream first
    /// yields a `None` item, and then this stream will also end.
    ///
    /// # Example
    ///
    /// Using `StreamNotifyClose` to handle closed streams with `StreamMap`.
    ///
    /// ```
    /// use tokio_stream::{StreamExt, StreamMap, StreamNotifyClose};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut map = StreamMap::new();
    /// let stream = StreamNotifyClose::new(tokio_stream::iter(vec![0, 1]));
    /// let stream2 = StreamNotifyClose::new(tokio_stream::iter(vec![0, 1]));
    /// map.insert(0, stream);
    /// map.insert(1, stream2);
    /// while let Some((key, val)) = map.next().await {
    ///     match val {
    ///         Some(val) => println!("got {val:?} from stream {key:?}"),
    ///         None => println!("stream {key:?} closed"),
    ///     }
    /// }
    /// # }
    /// ```
    #[must_use = "streams do nothing unless polled"]
    pub struct StreamNotifyClose<S> {
        #[pin]
        inner: Option<S>,
    }
}

impl<S> StreamNotifyClose<S> {
    /// Create a new `StreamNotifyClose`.
    pub fn new(stream: S) -> Self {
        Self {
            inner: Some(stream),
        }
    }

    /// Get back the inner `Stream`.
    ///
    /// Returns `None` if the stream has reached its end.
    pub fn into_inner(self) -> Option<S> {
        self.inner
    }
}

impl<S> AsyncIterator for StreamNotifyClose<S>
where
    S: AsyncIterator,
{
    type Item = Option<S::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        // We can't invoke poll_next after it ended, so we unset the inner stream as a marker.
        match self
            .as_mut()
            .project()
            .inner
            .as_pin_mut()
            .map(|stream| AsyncIterator::poll_next(stream, cx))
        {
            Some(PollNext::Item(item)) => PollNext::Item(Some(item)),
            Some(PollNext::Done) => {
                self.project().inner.set(None);
                PollNext::Item(None)
            }
            Some(PollNext::Pending) => PollNext::Pending,
            None => PollNext::Done,
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match self.project().inner.as_pin_mut() {
            Some(stream) => stream.poll_progress(cx),
            None => Poll::Ready(()),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        if let Some(inner) = &self.inner {
            // We always return +1 because when there's a stream there's at least one more item.
            let (l, u) = inner.size_hint();
            (l.saturating_add(1), u.and_then(|u| u.checked_add(1)))
        } else {
            (0, Some(0))
        }
    }
}
