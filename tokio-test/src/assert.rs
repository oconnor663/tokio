use core::async_iter::PollNext;
use core::fmt;
use core::task::Poll;

#[doc(hidden)]
pub trait AssertReady {
    type Output;

    fn assert_ready(self) -> Self::Output;
    fn assert_ready_with(self, msg: fmt::Arguments<'_>) -> Self::Output;
}

impl<T> AssertReady for Poll<T> {
    type Output = T;

    fn assert_ready(self) -> T {
        match self {
            Poll::Ready(v) => v,
            Poll::Pending => panic!("pending"),
        }
    }

    fn assert_ready_with(self, msg: fmt::Arguments<'_>) -> T {
        match self {
            Poll::Ready(v) => v,
            Poll::Pending => panic!("pending; {msg}"),
        }
    }
}

impl<T> AssertReady for PollNext<T> {
    type Output = Option<T>;

    fn assert_ready(self) -> Option<T> {
        match self {
            PollNext::Item(v) => Some(v),
            PollNext::Done => None,
            PollNext::Pending => panic!("pending"),
        }
    }

    fn assert_ready_with(self, msg: fmt::Arguments<'_>) -> Option<T> {
        match self {
            PollNext::Item(v) => Some(v),
            PollNext::Done => None,
            PollNext::Pending => panic!("pending; {msg}"),
        }
    }
}

#[doc(hidden)]
pub trait AssertPending {
    fn assert_pending(self);
    fn assert_pending_with(self, msg: fmt::Arguments<'_>);
}

impl<T> AssertPending for Poll<T> {
    fn assert_pending(self) {
        match self {
            Poll::Pending => {}
            Poll::Ready(_) => panic!("ready"),
        }
    }

    fn assert_pending_with(self, msg: fmt::Arguments<'_>) {
        match self {
            Poll::Pending => {}
            Poll::Ready(_) => panic!("ready; {msg}"),
        }
    }
}

impl<T> AssertPending for PollNext<T> {
    fn assert_pending(self) {
        match self {
            PollNext::Pending => {}
            PollNext::Item(_) => panic!("item"),
            PollNext::Done => panic!("done"),
        }
    }

    fn assert_pending_with(self, msg: fmt::Arguments<'_>) {
        match self {
            PollNext::Pending => {}
            PollNext::Item(_) => panic!("item; {msg}"),
            PollNext::Done => panic!("done; {msg}"),
        }
    }
}
