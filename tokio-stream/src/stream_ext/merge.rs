use crate::stream_ext::Fuse;

use core::async_iter::{AsyncIterator, PollNext};
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_core::FusedStream;
use pin_project_lite::pin_project;

pin_project! {
    /// Stream returned by the [`merge`](super::StreamExt::merge) method.
    pub struct Merge<T: AsyncIterator, U: AsyncIterator<Item = T::Item>> {
        #[pin]
        a: Fuse<T>,
        #[pin]
        b: Fuse<U>,
        a_item: Option<T::Item>,
        b_item: Option<T::Item>,
        a_pending: bool,
        b_pending: bool,
        // When `true`, poll `a` first, otherwise, `poll` b`.
        a_first: bool,
    }
}

impl<T, U> Merge<T, U>
where
    T: AsyncIterator,
    U: AsyncIterator<Item = T::Item>,
{
    pub(super) fn new(a: T, b: U) -> Merge<T, U>
    where
        T: AsyncIterator,
        U: AsyncIterator<Item = T::Item>,
    {
        Merge {
            a: Fuse::new(a),
            b: Fuse::new(b),
            a_item: None,
            b_item: None,
            a_pending: false,
            b_pending: false,
            a_first: true,
        }
    }
}

impl<T, U> AsyncIterator for Merge<T, U>
where
    T: AsyncIterator,
    U: AsyncIterator<Item = T::Item>,
{
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<T::Item> {
        let me = self.project();
        let a_first = *me.a_first;

        // Toggle the flag
        *me.a_first = !a_first;

        if a_first {
            poll_next(
                me.a,
                me.a_item,
                me.a_pending,
                me.b,
                me.b_item,
                me.b_pending,
                cx,
            )
        } else {
            poll_next(
                me.b,
                me.b_item,
                me.b_pending,
                me.a,
                me.a_item,
                me.a_pending,
                cx,
            )
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let me = self.project();

        let a = poll_progress_child(me.a, me.a_item, me.a_pending, cx);
        let b = poll_progress_child(me.b, me.b_item, me.b_pending, cx);

        if a.is_pending() || b.is_pending() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let a_item = usize::from(self.a_item.is_some());
        let b_item = usize::from(self.b_item.is_some());
        let (low, high) = super::merge_size_hints(self.a.size_hint(), self.b.size_hint());
        (
            low.saturating_add(a_item).saturating_add(b_item),
            high.and_then(|high| high.checked_add(a_item)?.checked_add(b_item)),
        )
    }
}

impl<T, U> FusedStream for Merge<T, U>
where
    T: AsyncIterator,
    U: AsyncIterator<Item = T::Item>,
{
    fn is_terminated(&self) -> bool {
        self.a_item.is_none()
            && self.b_item.is_none()
            && self.a.is_terminated()
            && self.b.is_terminated()
    }
}

fn poll_next<T, U>(
    first: Pin<&mut Fuse<T>>,
    first_item: &mut Option<T::Item>,
    first_pending: &mut bool,
    second: Pin<&mut Fuse<U>>,
    second_item: &mut Option<U::Item>,
    second_pending: &mut bool,
    cx: &mut Context<'_>,
) -> PollNext<T::Item>
where
    T: AsyncIterator,
    U: AsyncIterator<Item = T::Item>,
{
    let mut done = true;

    match poll_next_child(first, first_item, first_pending, cx) {
        PollNext::Item(val) => return PollNext::Item(val),
        PollNext::Done => {}
        PollNext::Pending => done = false,
    }

    match poll_next_child(second, second_item, second_pending, cx) {
        PollNext::Item(val) => return PollNext::Item(val),
        PollNext::Done => {}
        PollNext::Pending => done = false,
    }

    if done {
        PollNext::Done
    } else {
        PollNext::Pending
    }
}

fn poll_next_child<T>(
    stream: Pin<&mut Fuse<T>>,
    slot: &mut Option<T::Item>,
    pending: &mut bool,
    cx: &mut Context<'_>,
) -> PollNext<T::Item>
where
    T: AsyncIterator,
{
    if let Some(item) = slot.take() {
        return PollNext::Item(item);
    }

    match stream.poll_next(cx) {
        PollNext::Item(item) => {
            *pending = false;
            PollNext::Item(item)
        }
        PollNext::Pending => {
            *pending = true;
            PollNext::Pending
        }
        PollNext::Done => {
            *pending = false;
            PollNext::Done
        }
    }
}

fn poll_progress_child<T>(
    mut stream: Pin<&mut Fuse<T>>,
    slot: &mut Option<T::Item>,
    pending: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<()>
where
    T: AsyncIterator,
{
    if slot.is_some() {
        return stream.poll_progress(cx);
    }

    match stream.as_mut().poll_next(cx) {
        PollNext::Item(item) => {
            *pending = false;
            *slot = Some(item);
            stream.poll_progress(cx)
        }
        PollNext::Pending => {
            *pending = true;
            Poll::Pending
        }
        PollNext::Done => {
            *pending = false;
            Poll::Ready(())
        }
    }
}
