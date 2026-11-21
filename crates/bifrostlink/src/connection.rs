use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc::{Sender, UnboundedSender};
use tracing::{debug, warn};

use crate::{AddressT, Port, event::RootEvent, outbox::Outbox, util::AbortOnDrop};

#[derive(Debug)]
pub struct Connection<Address> {
	pub(crate) address: Address,
	pub(crate) outbox: Arc<Outbox>,
	/// Sender part of a deconstructed port
	port_sender: Sender<Bytes>,
	#[allow(dead_code)]
	port_abort: AbortOnDrop,
	#[allow(dead_code)]
	abort: AbortOnDrop,
	#[allow(dead_code)]
	pump_abort: AbortOnDrop,
}
impl<Address: AddressT> Connection<Address> {
	pub(crate) fn new(
		address: Address,
		port: Port,
		output: UnboundedSender<RootEvent<Address>>,
	) -> Self {
		let Port {
			sender,
			mut receiver,
			abort_handle: port_abort,
		} = port;

		let packet_source = address.clone();
		let join_handle = tokio::task::spawn(async move {
			while let Some(input) = receiver.recv().await {
				if let Err(e) = output.send(
					ConnectionMessage {
						packet_source: packet_source.clone(),
						message: input,
					}
					.into(),
				) {
					warn!("port to rpc sender failed: {e}");
					break;
				}
			}
			debug!("port data ended");
			if let Err(e) = output.send(
				ConnectionEnding {
					from: packet_source,
				}
				.into(),
			) {
				warn!("port to rpc ending sender failed: {e}");
			}
		});
		let abort = AbortOnDrop(join_handle.abort_handle());

		let outbox = Arc::new(Outbox::default());
		let pump = tokio::task::spawn({
			let outbox = outbox.clone();
			let sender = sender.clone();
			async move {
				while let Some(message) = outbox.next().await {
					if sender.send(message).await.is_err() {
						break;
					}
				}
				outbox.close();
			}
		});
		let pump_abort = AbortOnDrop(pump.abort_handle());

		Self {
			address,
			outbox,
			port_sender: sender,
			port_abort,
			abort,
			pump_abort,
		}
	}

	pub(crate) fn is_closed(&self) -> bool {
		self.port_sender.is_closed() || self.outbox.is_closed()
	}
}

impl<Address> Drop for Connection<Address> {
	fn drop(&mut self) {
		self.outbox.close();
	}
}

#[derive(Debug)]
pub struct ConnectionMessage<Address> {
	/// Direct connection, which was sent this message
	/// Not the one, from which the message is originally set from
	pub(crate) packet_source: Address,
	pub(crate) message: Bytes,
}
#[derive(Debug)]
pub struct ConnectionEnding<Address> {
	pub(crate) from: Address,
}
