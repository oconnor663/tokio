//! Benchmark the delay in propagating OS signals to any listeners.
#![cfg(unix)]

use criterion::{criterion_group, criterion_main, Criterion};
use tokio::runtime;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::mpsc;

pub fn send_signal(signal: libc::c_int) {
    use libc::{getpid, kill};

    unsafe {
        assert_eq!(kill(getpid(), signal), 0);
    }
}

fn drain_pending(rx: &mut mpsc::Receiver<()>) {
    while rx.try_recv().is_ok() {}
}

fn many_signals(c: &mut Criterion) {
    if !std::env::args().any(|arg| arg == "--bench") {
        return;
    }

    let num_signals = 10;
    let (tx, mut rx) = mpsc::channel(num_signals);
    let num_listeners = num_signals * 2;
    let (ready_tx, mut ready_rx) = mpsc::channel(num_listeners);

    // Intentionally single threaded to measure delays in propagating wakes
    let rt = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let spawn_signal = |kind| {
        let tx = tx.clone();
        let ready_tx = ready_tx.clone();
        rt.spawn(async move {
            let mut signal = signal(kind).expect("failed to create signal");
            let _ = ready_tx.send(()).await;

            while signal.recv().await.is_some() {
                if tx.send(()).await.is_err() {
                    break;
                }
            }
        });
    };

    for _ in 0..num_signals {
        // Pick some random signals which don't terminate the test harness
        spawn_signal(SignalKind::child());
        spawn_signal(SignalKind::io());
    }
    drop(tx);
    drop(ready_tx);

    rt.block_on(async {
        for _ in 0..num_listeners {
            ready_rx.recv().await.expect("listener registration failed");
        }
    });

    c.bench_function("many_signals", |b| {
        b.iter(|| {
            rt.block_on(async {
                drain_pending(&mut rx);
                send_signal(libc::SIGCHLD);
                rx.recv().await.expect("channel closed");

                drain_pending(&mut rx);
                send_signal(libc::SIGIO);
                rx.recv().await.expect("channel closed");
                drain_pending(&mut rx);
            });
        })
    });
}

criterion_group!(signal_group, many_signals);

criterion_main!(signal_group);
