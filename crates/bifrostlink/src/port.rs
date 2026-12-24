use std::future::Future;

use bytes::Bytes;
use tokio::sync::mpsc::{Receiver, Sender, channel};

use crate::util::AbortOnDrop;

/// Transport abstraction, duplex message-based stream
pub(crate) const INBOUND: usize = 16;

#[derive(Debug)]
pub struct Port {
	pub(crate) sender: Sender<Bytes>,
	pub(crate) receiver: Receiver<Bytes>,
	pub(crate) abort_handle: AbortOnDrop,
}
impl Port {
	pub fn new<F: Future<Output = ()> + Send + 'static>(
		handle: impl FnOnce(Receiver<Bytes>, Sender<Bytes>) -> F,
	) -> Self {
		// Bounded should work just fine, due to OS stdio backpressure?
		let (sender, rx) = channel(1);
		let (tx, receiver) = channel(INBOUND);

		let join_handle = tokio::task::spawn(handle(rx, tx));
		let abort_handle = AbortOnDrop(join_handle.abort_handle());

		Self {
			sender,
			receiver,
			abort_handle,
		}
	}
	#[cfg(test)]
	pub(crate) fn pair() -> (Self, Self) {
		let ((a_out, a_in), (b_out, b_in)) = (channel(INBOUND), channel(INBOUND));
		let port = |sender, receiver| Self {
			sender,
			receiver,
			abort_handle: AbortOnDrop(tokio::spawn(async {}).abort_handle()),
		};
		(port(a_out, b_in), port(b_out, a_in))
	}
}
