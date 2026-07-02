use core::async_iter::{AsyncIterator, PollNext};
use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_core::FusedStream;
use pin_project_lite::pin_project;

pin_project! {
    /// Stream for the [`map_while`](super::StreamExt::map_while) method.
    #[must_use = "streams do nothing unless polled"]
    pub struct MapWhile<St, F> {
        #[pin]
        stream: St,
        f: F,
        done: bool,
    }
}

impl<St, F> FusedStream for MapWhile<St, F>
where
    Self: AsyncIterator,
{
    fn is_terminated(&self) -> bool {
        self.done
    }
}

impl<St, F> fmt::Debug for MapWhile<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapWhile")
            .field("stream", &self.stream)
            .field("done", &self.done)
            .finish()
    }
}

impl<St, F> MapWhile<St, F> {
    pub(super) fn new(stream: St, f: F) -> Self {
        MapWhile {
            stream,
            f,
            done: false,
        }
    }
}

impl<St, F, T> AsyncIterator for MapWhile<St, F>
where
    St: AsyncIterator,
    F: FnMut(St::Item) -> Option<T>,
{
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<T> {
        let me = self.project();
        if *me.done {
            return PollNext::Done;
        }

        let f = me.f;
        match me.stream.poll_next(cx) {
            PollNext::Item(item) => match f(item) {
                Some(item) => PollNext::Item(item),
                None => {
                    *me.done = true;
                    PollNext::Done
                }
            },
            PollNext::Pending => PollNext::Pending,
            PollNext::Done => {
                *me.done = true;
                PollNext::Done
            }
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
