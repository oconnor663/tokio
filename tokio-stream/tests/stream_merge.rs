#![feature(async_iterator)]

use core::async_iter::{AsyncIterator, PollNext};

use std::task::Poll;

use tokio_stream::{self as stream, StreamExt};
use tokio_test::task;

mod support {
    pub(crate) mod mpsc;
}

use support::mpsc;

macro_rules! assert_next_pending {
    ($e:expr) => {
        match $e {
            PollNext::Pending => {}
            PollNext::Item(_) => panic!("item"),
            PollNext::Done => panic!("done"),
        }
    };
}

macro_rules! assert_next_item {
    ($e:expr, $expect:expr) => {
        match $e {
            PollNext::Item(item) => assert_eq!(item, $expect),
            PollNext::Pending => panic!("pending"),
            PollNext::Done => panic!("done"),
        }
    };
}

macro_rules! assert_next_done {
    ($e:expr) => {
        match $e {
            PollNext::Done => {}
            PollNext::Item(_) => panic!("item"),
            PollNext::Pending => panic!("pending"),
        }
    };
}

#[tokio::test]
async fn merge_sync_streams() {
    let mut s = stream::iter(vec![0, 2, 4, 6]).merge(stream::iter(vec![1, 3, 5]));

    for i in 0..7 {
        let rem = 7 - i;
        assert_eq!(s.size_hint(), (rem, Some(rem)));
        assert_eq!(Some(i), s.next().await);
    }

    assert!(s.next().await.is_none());
}

#[tokio::test]
async fn merge_async_streams() {
    let (tx1, rx1) = mpsc::unbounded_channel_stream();
    let (tx2, rx2) = mpsc::unbounded_channel_stream();

    let mut rx = task::spawn(rx1.merge(rx2));

    assert_eq!(rx.size_hint(), (0, None));

    assert_next_pending!(rx.poll_next());

    tx1.send(1).unwrap();

    assert!(rx.is_woken());
    assert_next_item!(rx.poll_next(), 1);

    assert_next_pending!(rx.poll_next());
    tx2.send(2).unwrap();

    assert!(rx.is_woken());
    assert_next_item!(rx.poll_next(), 2);
    assert_next_pending!(rx.poll_next());

    drop(tx1);
    assert!(rx.is_woken());
    assert_next_pending!(rx.poll_next());

    tx2.send(3).unwrap();
    assert!(rx.is_woken());
    assert_next_item!(rx.poll_next(), 3);
    assert_next_pending!(rx.poll_next());

    drop(tx2);
    assert!(rx.is_woken());
    assert_next_done!(rx.poll_next());
}

#[test]
fn size_overflow() {
    struct Monster;

    impl AsyncIterator for Monster {
        type Item = ();

        fn poll_next(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> PollNext<()> {
            panic!()
        }

        fn poll_progress(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> Poll<()> {
            Poll::Ready(())
        }

        fn size_hint(&self) -> (usize, Option<usize>) {
            (usize::MAX, Some(usize::MAX))
        }
    }

    let m1 = Monster;
    let m2 = Monster;
    let m = m1.merge(m2);
    assert_eq!(m.size_hint(), (usize::MAX, None));
}
