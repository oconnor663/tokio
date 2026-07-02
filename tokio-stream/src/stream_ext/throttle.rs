//! Slow down a stream by enforcing a delay between items.

use tokio::time::{Duration, Instant, Sleep};

use core::async_iter::{AsyncIterator, PollNext};
use std::future::Future;
use std::pin::Pin;
use std::task::{self, Poll};

use pin_project_lite::pin_project;

pub(super) fn throttle<T>(duration: Duration, stream: T) -> Throttle<T>
where
    T: AsyncIterator,
{
    Throttle {
        delay: tokio::time::sleep_until(Instant::now() + duration),
        duration,
        has_delayed: true,
        item: None,
        stream,
    }
}

pin_project! {
    /// Stream for the [`throttle`](throttle) function. This object is `!Unpin`. If you need it to
    /// implement `Unpin` you can pin your throttle like this: `Box::pin(your_throttle)`.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Throttle<T: AsyncIterator> {
        #[pin]
        delay: Sleep,
        duration: Duration,

        // Set to true when `delay` has returned ready, but `stream` hasn't.
        has_delayed: bool,

        item: Option<T::Item>,

        // The stream to throttle
        #[pin]
        stream: T,
    }
}

impl<T: AsyncIterator> Throttle<T> {
    /// Acquires a reference to the underlying stream that this combinator is
    /// pulling from.
    pub fn get_ref(&self) -> &T {
        &self.stream
    }

    /// Acquires a mutable reference to the underlying stream that this combinator
    /// is pulling from.
    ///
    /// Note that care must be taken to avoid tampering with the state of the stream
    /// which may otherwise confuse this combinator.
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.stream
    }

    /// Consumes this combinator, returning the underlying stream.
    ///
    /// Note that this may discard intermediate state of this combinator, so care
    /// should be taken to avoid losing resources when this is called.
    pub fn into_inner(self) -> T {
        self.stream
    }
}

impl<T: AsyncIterator> AsyncIterator for Throttle<T> {
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> PollNext<Self::Item> {
        let mut me = self.project();
        let dur = *me.duration;

        if let Some(item) = me.item.take() {
            if !is_zero(dur) {
                me.delay.reset(Instant::now() + dur);
            }

            *me.has_delayed = false;
            return PollNext::Item(item);
        }

        if !*me.has_delayed && !is_zero(dur) {
            match me.delay.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    *me.has_delayed = true;
                }
                Poll::Pending => {
                    let _ = me.stream.poll_progress(cx);
                    return PollNext::Pending;
                }
            }
        }

        match me.stream.poll_next(cx) {
            PollNext::Item(value) => {
                if !is_zero(dur) {
                    me.delay.reset(Instant::now() + dur);
                }

                *me.has_delayed = false;
                PollNext::Item(value)
            }
            PollNext::Pending => PollNext::Pending,
            PollNext::Done => PollNext::Done,
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<()> {
        let mut me = self.project();
        let dur = *me.duration;

        if me.item.is_some() {
            return me.stream.poll_progress(cx);
        }

        if !*me.has_delayed && !is_zero(dur) {
            match me.delay.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    *me.has_delayed = true;
                }
                Poll::Pending => {
                    let _ = me.stream.poll_progress(cx);
                    return Poll::Pending;
                }
            }
        }

        match me.stream.as_mut().poll_next(cx) {
            PollNext::Item(value) => {
                *me.item = Some(value);
                me.stream.poll_progress(cx)
            }
            PollNext::Pending => Poll::Pending,
            PollNext::Done => Poll::Ready(()),
        }
    }
}

fn is_zero(dur: Duration) -> bool {
    dur == Duration::from_millis(0)
}
