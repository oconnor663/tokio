use core::async_iter::{AsyncIterator, PollNext};
use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_core::FusedStream;
use pin_project_lite::pin_project;

pin_project! {
    /// Stream for the [`take_while`](super::StreamExt::take_while) method.
    #[must_use = "streams do nothing unless polled"]
    pub struct TakeWhile<St, F> {
        #[pin]
        stream: St,
        predicate: F,
        done: bool,
    }
}

impl<St, F> fmt::Debug for TakeWhile<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TakeWhile")
            .field("stream", &self.stream)
            .field("done", &self.done)
            .finish()
    }
}

impl<St, F> TakeWhile<St, F> {
    pub(super) fn new(stream: St, predicate: F) -> Self {
        Self {
            stream,
            predicate,
            done: false,
        }
    }
}

impl<St, F> AsyncIterator for TakeWhile<St, F>
where
    St: AsyncIterator,
    F: FnMut(&St::Item) -> bool,
{
    type Item = St::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        if !*self.as_mut().project().done {
            match self.as_mut().project().stream.poll_next(cx) {
                PollNext::Item(item) => {
                    if !(self.as_mut().project().predicate)(&item) {
                        *self.as_mut().project().done = true;
                        PollNext::Done
                    } else {
                        PollNext::Item(item)
                    }
                }
                PollNext::Pending => PollNext::Pending,
                PollNext::Done => {
                    *self.as_mut().project().done = true;
                    PollNext::Done
                }
            }
        } else {
            PollNext::Done
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let me = self.project();
        if *me.done {
            Poll::Ready(())
        } else {
            me.stream.poll_progress(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            return (0, Some(0));
        }

        let (_, upper) = self.stream.size_hint();

        (0, upper)
    }
}

impl<St, F> FusedStream for TakeWhile<St, F>
where
    St: AsyncIterator,
    F: FnMut(&St::Item) -> bool,
{
    fn is_terminated(&self) -> bool {
        self.done
    }
}
