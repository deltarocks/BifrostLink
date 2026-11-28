use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc::{Sender, UnboundedSender};
use tokio::sync::oneshot;
use tracing::{debug, warn};

use crate::outbox::{Barrier, Outbox};
use crate::packet::RequestId;
use crate::{AddressT, Port, event::RootEvent, util::AbortOnDrop};

#[derive(Debug)]
pub struct Connection<Address> {
	pub(crate) address: Address,
	pub(crate) outbox: Arc<Outbox<Address>>,
	pub(crate) acks: HashMap<RequestId, (u16, Barrier)>,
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
		capacity: u16,
	) -> Self {
		let Port {
			sender,
			mut receiver,
			abort_handle: port_abort,
		} = port;

		let outbox = Arc::new(Outbox::new(address.clone(), capacity));
		let packet_source = address.clone();
		let join_handle = tokio::task::spawn({
			let outbox = outbox.clone();
			async move {
				loop {
					let input = tokio::select! {
						biased;
						_ = outbox.closed() => None,
						input = receiver.recv() => input,
					};
					let Some(input) = input else {
						break;
					};
					let (done, processed) = oneshot::channel();
					if let Err(e) = output.send(
						ConnectionMessage {
							packet_source: packet_source.clone(),
							link: outbox.clone(),
							message: input,
							done,
						}
						.into(),
					) {
						warn!("port to rpc sender failed: {e}");
						break;
					}
					tokio::select! {
						biased;
						_ = outbox.closed() => break,
						_ = processed => {}
					}
				}
				if outbox.overflowed() {
					warn!("{packet_source:?} stopped reading, dropping its connection");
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
			}
		});
		let abort = AbortOnDrop(join_handle.abort_handle());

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
			acks: HashMap::new(),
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
	pub(crate) link: Arc<Outbox<Address>>,
	pub(crate) message: Bytes,
	pub(crate) done: oneshot::Sender<()>,
}
#[derive(Debug)]
pub struct ConnectionEnding<Address> {
	pub(crate) from: Address,
}
