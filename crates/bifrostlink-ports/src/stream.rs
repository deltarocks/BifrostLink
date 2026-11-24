use std::fmt::Display;

use bifrostlink::Port;
use bytes::Bytes;
use futures::{Sink, SinkExt as _, Stream, StreamExt as _};
use tokio::select;
use tokio::sync::mpsc::{Receiver, UnboundedSender};
use tracing::{debug, error};

pub fn from_stream<S, E>(stream: S) -> Port
where
	S: Stream<Item = Result<Bytes, E>> + Sink<Bytes> + Send + 'static,
	E: Display + 'static,
	<S as Sink<Bytes>>::Error: Display,
{
	Port::new(|rx, tx| run(stream, rx, tx))
}

async fn run<S, E>(stream: S, mut rx: Receiver<Bytes>, tx: UnboundedSender<Bytes>)
where
	S: Stream<Item = Result<Bytes, E>> + Sink<Bytes>,
	E: Display,
	<S as Sink<Bytes>>::Error: Display,
{
	let (mut sink, mut stream) = stream.split();
	let input = async move {
		while let Some(item) = stream.next().await {
			match item {
				Ok(msg) => {
					if tx.send(msg).is_err() {
						break;
					}
				}
				Err(e) => {
					error!("stream read failed: {e}");
					break;
				}
			}
		}
		debug!("input stream end");
	};
	let output = async move {
		while let Some(msg) = rx.recv().await {
			if let Err(e) = sink.send(msg).await {
				error!("sink write failed: {e}");
				return;
			}
		}
		if let Err(e) = sink.close().await {
			error!("sink close failed: {e}");
		}
		debug!("output stream end");
	};
	select! {
		_ = input => {}
		_ = output => {}
	}
}

#[cfg(test)]
mod tests {
	use std::pin::Pin;
	use std::task::{Context, Poll};

	use futures::channel::mpsc::{self, SendError};
	use tokio::sync::mpsc::{channel, unbounded_channel};
	use tokio::task::JoinHandle;

	use super::*;

	struct Channel {
		incoming: mpsc::UnboundedReceiver<Result<Bytes, String>>,
		outgoing: mpsc::UnboundedSender<Bytes>,
	}
	impl Stream for Channel {
		type Item = Result<Bytes, String>;
		fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
			self.incoming.poll_next_unpin(cx)
		}
	}
	impl Sink<Bytes> for Channel {
		type Error = SendError;
		fn poll_ready(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
		) -> Poll<Result<(), SendError>> {
			self.outgoing.poll_ready_unpin(cx)
		}
		fn start_send(mut self: Pin<&mut Self>, item: Bytes) -> Result<(), SendError> {
			self.outgoing.start_send_unpin(item)
		}
		fn poll_flush(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
		) -> Poll<Result<(), SendError>> {
			self.outgoing.poll_flush_unpin(cx)
		}
		fn poll_close(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
		) -> Poll<Result<(), SendError>> {
			self.outgoing.poll_close_unpin(cx)
		}
	}

	struct Harness {
		remote_tx: mpsc::UnboundedSender<Result<Bytes, String>>,
		remote_rx: mpsc::UnboundedReceiver<Bytes>,
		port_tx: tokio::sync::mpsc::Sender<Bytes>,
		port_rx: tokio::sync::mpsc::UnboundedReceiver<Bytes>,
		task: JoinHandle<()>,
	}

	fn pair() -> (
		Channel,
		mpsc::UnboundedSender<Result<Bytes, String>>,
		mpsc::UnboundedReceiver<Bytes>,
	) {
		let (remote_tx, incoming) = mpsc::unbounded();
		let (outgoing, remote_rx) = mpsc::unbounded();
		(Channel { incoming, outgoing }, remote_tx, remote_rx)
	}

	fn start() -> Harness {
		let (stream, remote_tx, remote_rx) = pair();
		let (port_tx, rx) = channel(1);
		let (tx, port_rx) = unbounded_channel();
		let task = tokio::spawn(run(stream, rx, tx));
		Harness {
			remote_tx,
			remote_rx,
			port_tx,
			port_rx,
			task,
		}
	}

	#[tokio::test]
	async fn forwards_both_directions() {
		let mut h = start();
		h.remote_tx
			.unbounded_send(Ok(Bytes::from_static(b"in")))
			.unwrap();
		assert_eq!(h.port_rx.recv().await.unwrap(), "in");
		h.port_tx.send(Bytes::from_static(b"out")).await.unwrap();
		assert_eq!(h.remote_rx.next().await.unwrap(), "out");
	}

	#[tokio::test]
	async fn ends_on_stream_end() {
		let mut h = start();
		drop(h.remote_tx);
		h.task.await.unwrap();
		assert!(h.port_rx.recv().await.is_none());
	}

	#[tokio::test]
	async fn ends_on_stream_error() {
		let mut h = start();
		h.remote_tx.unbounded_send(Err("boom".to_owned())).unwrap();
		h.task.await.unwrap();
		assert!(h.port_rx.recv().await.is_none());
	}

	#[tokio::test]
	async fn ends_on_port_close() {
		let mut h = start();
		drop(h.port_tx);
		h.task.await.unwrap();
		assert!(h.remote_rx.next().await.is_none());
	}

	#[tokio::test]
	async fn ends_on_sink_error() {
		let h = start();
		drop(h.remote_rx);
		h.port_tx.send(Bytes::from_static(b"out")).await.unwrap();
		h.task.await.unwrap();
	}

	#[tokio::test]
	async fn from_stream_accepts_channel() {
		let (stream, _remote_tx, _remote_rx) = pair();
		drop(from_stream(stream));
	}
}
