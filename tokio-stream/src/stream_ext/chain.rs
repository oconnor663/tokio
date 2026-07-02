use crate::stream_ext::Fuse;

use core::async_iter::{AsyncIterator, PollNext};
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_core::FusedStream;
use pin_project_lite::pin_project;

pin_project! {
    /// Stream returned by the [`chain`](super::StreamExt::chain) method.
    pub struct Chain<T, U> {
        #[pin]
        a: Fuse<T>,
        #[pin]
        b: U,
    }
}

impl<T, U> Chain<T, U> {
    pub(super) fn new(a: T, b: U) -> Chain<T, U>
    where
        T: AsyncIterator,
        U: AsyncIterator,
    {
        Chain { a: Fuse::new(a), b }
    }
}

impl<T, U> AsyncIterator for Chain<T, U>
where
    T: AsyncIterator,
    U: AsyncIterator<Item = T::Item>,
{
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<T::Item> {
        let me = self.project();

        match me.a.poll_next(cx) {
            PollNext::Item(v) => PollNext::Item(v),
            PollNext::Pending => {
                let _ = me.b.poll_progress(cx);
                PollNext::Pending
            }
            PollNext::Done => me.b.poll_next(cx),
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let me = self.project();
        if me.a.is_terminated() {
            return me.b.poll_progress(cx);
        }

        let a = me.a.poll_progress(cx);
        let b = me.b.poll_progress(cx);
        if a.is_pending() || b.is_pending() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        super::merge_size_hints(self.a.size_hint(), self.b.size_hint())
    }
}

impl<T, U> FusedStream for Chain<T, U>
where
    T: AsyncIterator,
    U: FusedStream<Item = T::Item>,
{
    fn is_terminated(&self) -> bool {
        self.a.is_terminated() && self.b.is_terminated()
    }
}
