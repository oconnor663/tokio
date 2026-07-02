use crate::stream_ext::Fuse;
use tokio::time::{Instant, Sleep};

use core::async_iter::{AsyncIterator, PollNext};
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_core::FusedStream;
use pin_project_lite::pin_project;
use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;

pin_project! {
    /// Stream returned by the [`timeout`](super::StreamExt::timeout) method.
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub struct Timeout<S: AsyncIterator> {
        #[pin]
        stream: Fuse<S>,
        #[pin]
        deadline: Sleep,
        duration: Duration,
        poll_deadline: bool,
        outputs: VecDeque<Result<S::Item, Elapsed>>,
        stream_item_buffered: bool,
    }
}

/// Error returned by `Timeout` and `TimeoutRepeating`.
#[derive(Debug, PartialEq, Eq)]
pub struct Elapsed(());

impl<S: AsyncIterator> Timeout<S> {
    pub(super) fn new(stream: S, duration: Duration) -> Self {
        let next = Instant::now() + duration;
        let deadline = tokio::time::sleep_until(next);

        Timeout {
            stream: Fuse::new(stream),
            deadline,
            duration,
            poll_deadline: true,
            outputs: VecDeque::new(),
            stream_item_buffered: false,
        }
    }
}

impl<S: AsyncIterator> AsyncIterator for Timeout<S> {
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
                let next = Instant::now() + *me.duration;
                me.deadline.reset(next);
                *me.poll_deadline = true;
                return PollNext::Item(Ok(item));
            }
            PollNext::Pending => {}
            PollNext::Done => return PollNext::Done,
        };

        if *me.poll_deadline && !me.stream.is_terminated() {
            match me.deadline.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    *me.poll_deadline = false;
                    return PollNext::Item(Err(Elapsed::new()));
                }
                Poll::Pending => {}
            }
        }

        PollNext::Pending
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
                    let next = Instant::now() + *me.duration;
                    me.deadline.as_mut().reset(next);
                    *me.poll_deadline = true;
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

        if *me.poll_deadline {
            match me.deadline.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    *me.poll_deadline = false;
                    me.outputs.push_back(Err(Elapsed::new()));
                }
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
        let (lower, upper) = self.stream.size_hint();

        // The timeout stream may insert an error before and after each message
        // from the underlying stream, but no more than one error between each
        // message. Hence the upper bound is computed as 2x+1.

        // Using a helper function to enable use of question mark operator.
        fn twice_plus_one(value: Option<usize>) -> Option<usize> {
            value?.checked_mul(2)?.checked_add(1)
        }

        (
            lower.saturating_add(self.outputs.len()),
            twice_plus_one(upper).and_then(|upper| upper.checked_add(self.outputs.len())),
        )
    }
}

impl<S> FusedStream for Timeout<S>
where
    S: AsyncIterator,
{
    fn is_terminated(&self) -> bool {
        self.outputs.is_empty() && self.stream.is_terminated()
    }
}

// ===== impl Elapsed =====

impl Elapsed {
    pub(crate) fn new() -> Self {
        Elapsed(())
    }
}

impl fmt::Display for Elapsed {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        "deadline has elapsed".fmt(fmt)
    }
}

impl std::error::Error for Elapsed {}

impl From<Elapsed> for std::io::Error {
    fn from(_err: Elapsed) -> std::io::Error {
        std::io::ErrorKind::TimedOut.into()
    }
}
