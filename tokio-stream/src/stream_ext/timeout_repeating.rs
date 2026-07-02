use crate::stream_ext::Fuse;
use crate::Elapsed;
use tokio::time::Interval;

use core::async_iter::{AsyncIterator, PollNext};
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_core::FusedStream;
use pin_project_lite::pin_project;
use std::collections::VecDeque;

pin_project! {
    /// Stream returned by the [`timeout_repeating`](super::StreamExt::timeout_repeating) method.
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub struct TimeoutRepeating<S: AsyncIterator> {
        #[pin]
        stream: Fuse<S>,
        #[pin]
        interval: Interval,
        outputs: VecDeque<Result<S::Item, Elapsed>>,
        stream_item_buffered: bool,
    }
}

impl<S: AsyncIterator> TimeoutRepeating<S> {
    pub(super) fn new(stream: S, interval: Interval) -> Self {
        TimeoutRepeating {
            stream: Fuse::new(stream),
            interval,
            outputs: VecDeque::new(),
            stream_item_buffered: false,
        }
    }
}

impl<S: AsyncIterator> AsyncIterator for TimeoutRepeating<S> {
    type Item = Result<S::Item, Elapsed>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut me = self.project();

        if let Some(output) = me.outputs.pop_front() {
            if output.is_ok() {
                *me.stream_item_buffered = false;
            }
            return PollNext::Item(output);
        }

        if *me.stream_item_buffered {
            return PollNext::Pending;
        }

        match me.stream.as_mut().poll_next(cx) {
            PollNext::Item(item) => {
                me.interval.reset();
                return PollNext::Item(Ok(item));
            }
            PollNext::Pending => {}
            PollNext::Done => return PollNext::Done,
        };

        match me.interval.poll_tick(cx) {
            Poll::Ready(_) => PollNext::Item(Err(Elapsed::new())),
            Poll::Pending => PollNext::Pending,
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut me = self.project();
        let mut pending = false;

        if *me.stream_item_buffered {
            if me.stream.as_mut().poll_progress(cx).is_pending() {
                pending = true;
            }
        } else {
            match me.stream.as_mut().poll_next(cx) {
                PollNext::Item(item) => {
                    me.interval.reset();
                    *me.stream_item_buffered = true;
                    me.outputs.push_back(Ok(item));
                    if me.stream.as_mut().poll_progress(cx).is_pending() {
                        pending = true;
                    }
                }
                PollNext::Pending => pending = true,
                PollNext::Done => {}
            }
        }

        if !me.stream.is_terminated() {
            match me.interval.poll_tick(cx) {
                Poll::Ready(_) => me.outputs.push_back(Err(Elapsed::new())),
                Poll::Pending => pending = true,
            }
        }

        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, _) = self.stream.size_hint();

        // The timeout stream may insert an error an infinite number of times.
        (lower.saturating_add(self.outputs.len()), None)
    }
}

impl<S> FusedStream for TimeoutRepeating<S>
where
    S: AsyncIterator,
{
    fn is_terminated(&self) -> bool {
        self.outputs.is_empty() && self.stream.is_terminated()
    }
}
