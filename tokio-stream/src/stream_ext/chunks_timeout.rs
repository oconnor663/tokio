use crate::stream_ext::Fuse;
use tokio::time::{sleep, Sleep};

use core::async_iter::{AsyncIterator, PollNext};
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;
use std::time::Duration;

pin_project! {
    /// Stream returned by the [`chunks_timeout`](super::StreamExt::chunks_timeout) method.
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub struct ChunksTimeout<S: AsyncIterator> {
        #[pin]
        stream: Fuse<S>,
        #[pin]
        deadline: Option<Sleep>,
        duration: Duration,
        ready: Option<Vec<S::Item>>,
        items: Vec<S::Item>,
        cap: usize, // https://github.com/rust-lang/futures-rs/issues/1475
    }
}

impl<S: AsyncIterator> ChunksTimeout<S> {
    pub(super) fn new(stream: S, max_size: usize, duration: Duration) -> Self {
        ChunksTimeout {
            stream: Fuse::new(stream),
            deadline: None,
            duration,
            ready: None,
            items: Vec::with_capacity(max_size),
            cap: max_size,
        }
    }

    /// Consumes the [`ChunksTimeout`] and then returns all buffered items.
    pub fn into_remainder(mut self: Pin<&mut Self>) -> Vec<S::Item> {
        let me = self.as_mut().project();
        let mut remainder = me.ready.take().unwrap_or_default();
        remainder.extend(std::mem::take(me.items));
        remainder
    }
}

impl<S: AsyncIterator> AsyncIterator for ChunksTimeout<S> {
    type Item = Vec<S::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut me = self.as_mut().project();
        if let Some(items) = me.ready.take() {
            return PollNext::Item(items);
        }

        loop {
            match me.stream.as_mut().poll_next(cx) {
                PollNext::Pending => break,
                PollNext::Item(item) => {
                    if me.items.is_empty() {
                        me.deadline.set(Some(sleep(*me.duration)));
                        me.items.reserve_exact(*me.cap);
                    }
                    me.items.push(item);
                    if me.items.len() >= *me.cap {
                        me.deadline.set(None);
                        return PollNext::Item(std::mem::take(me.items));
                    }
                }
                PollNext::Done => {
                    // Returning Some here is only correct because we fuse the inner stream.
                    return if me.items.is_empty() {
                        PollNext::Done
                    } else {
                        me.deadline.set(None);
                        PollNext::Item(std::mem::take(me.items))
                    };
                }
            }
        }

        if !me.items.is_empty() {
            if let Some(deadline) = me.deadline.as_mut().as_pin_mut() {
                match deadline.poll(cx) {
                    Poll::Ready(()) => {}
                    Poll::Pending => return PollNext::Pending,
                }
            }
            me.deadline.set(None);
            return PollNext::Item(std::mem::take(me.items));
        }

        PollNext::Pending
    }

    fn poll_progress(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut me = self.as_mut().project();

        if me.ready.is_some() {
            return me.stream.poll_progress(cx);
        }

        loop {
            match me.stream.as_mut().poll_next(cx) {
                PollNext::Item(item) => {
                    if me.items.is_empty() {
                        me.deadline.set(Some(sleep(*me.duration)));
                        me.items.reserve_exact(*me.cap);
                    }
                    me.items.push(item);
                    if me.items.len() >= *me.cap {
                        me.deadline.set(None);
                        *me.ready = Some(std::mem::take(me.items));
                        return me.stream.poll_progress(cx);
                    }
                }
                PollNext::Pending => break,
                PollNext::Done => {
                    if !me.items.is_empty() {
                        me.deadline.set(None);
                        *me.ready = Some(std::mem::take(me.items));
                    }
                    return Poll::Ready(());
                }
            }
        }

        if !me.items.is_empty() {
            if let Some(deadline) = me.deadline.as_mut().as_pin_mut() {
                match deadline.poll(cx) {
                    Poll::Ready(()) => {
                        me.deadline.set(None);
                        *me.ready = Some(std::mem::take(me.items));
                        return me.stream.poll_progress(cx);
                    }
                    Poll::Pending => {}
                }
            }
        }

        Poll::Pending
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let chunk_len = usize::from(self.ready.is_some() || !self.items.is_empty());
        let (lower, upper) = self.stream.size_hint();
        let lower = (lower / self.cap).saturating_add(chunk_len);
        let upper = upper.and_then(|x| x.checked_add(chunk_len));
        (lower, upper)
    }
}
