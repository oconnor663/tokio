#![allow(dead_code)]

use tokio::sync::mpsc::{self, Sender, UnboundedSender};
use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};

pub fn unbounded_channel_stream<T>() -> (UnboundedSender<T>, UnboundedReceiverStream<T>) {
    let (tx, rx) = mpsc::unbounded_channel();

    (tx, UnboundedReceiverStream::new(rx))
}

pub fn channel_stream<T>(size: usize) -> (Sender<T>, ReceiverStream<T>) {
    let (tx, rx) = mpsc::channel(size);

    (tx, ReceiverStream::new(rx))
}
