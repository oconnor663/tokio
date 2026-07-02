use core::async_iter::{AsyncIterator, PollNext};
use futures_core::FusedStream;
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// Stream returned by [`fuse()`][super::StreamExt::fuse].
    #[derive(Debug)]
    pub struct Fuse<T> {
        #[pin]
        stream: Option<T>,
    }
}

impl<T> Fuse<T>
where
    T: AsyncIterator,
{
    pub(crate) fn new(stream: T) -> Fuse<T> {
        Fuse {
            stream: Some(stream),
        }
    }
}

impl<T> AsyncIterator for Fuse<T>
where
    T: AsyncIterator,
{
    type Item = T::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<T::Item> {
        let res = match Option::as_pin_mut(self.as_mut().project().stream) {
            Some(stream) => stream.poll_next(cx),
            None => return PollNext::Done,
        };

        match res {
            PollNext::Item(item) => PollNext::Item(item),
            PollNext::Pending => PollNext::Pending,
            PollNext::Done => {
                // Do not poll the stream anymore
                self.as_mut().project().stream.set(None);
                PollNext::Done
            }
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match Option::as_pin_mut(self.project().stream) {
            Some(stream) => stream.poll_progress(cx),
            None => Poll::Ready(()),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self.stream {
            Some(ref stream) => stream.size_hint(),
            None => (0, Some(0)),
        }
    }
}

impl<T> FusedStream for Fuse<T>
where
    T: AsyncIterator,
{
    fn is_terminated(&self) -> bool {
        self.stream.is_none()
    }
}
