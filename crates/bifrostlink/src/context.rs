use std::sync::Arc;

use bytes::Bytes;

use crate::cap::{AnchorSendToken, CapHandle, CapId};
use crate::pds;
use crate::peer::DynPeer;
use crate::resource::{Cleanup, Pump, ResourceId, ResourceIds};

pub trait EncodeSink {
	fn encode_context(&mut self) -> &mut EncodeContext;
}

pub trait DecodeBacking {
	fn decode_context(&self) -> &DecodeContext;
}

pub type EncodeOutput = pds::Output<EncodeContext>;
pub type DecodeInput = pds::Input<'static, DecodeBytes>;

enum EncodeMode {
	Peer {
		peer: Arc<dyn DynPeer>,
		send_tokens: Vec<AnchorSendToken>,
	},
	Local {
		caps: Vec<CapHandle>,
	},
	#[cfg(test)]
	Detached {
		destination: Vec<u8>,
	},
}

pub struct EncodeContext {
	parked: Vec<(ResourceId, Cleanup)>,
	pumps: Vec<Pump>,
	mode: EncodeMode,
	owner_cap: Option<CapId>,
	own_resource_ids: Option<Arc<ResourceIds>>,
}

pub(crate) struct Collected {
	pub(crate) parked: Vec<(ResourceId, Cleanup)>,
	pub(crate) pumps: Vec<Pump>,
	pub(crate) local_caps: Vec<CapHandle>,
	pub(crate) send_tokens: Vec<AnchorSendToken>,
}

impl EncodeContext {
	fn new(mode: EncodeMode, owner_cap: Option<CapId>) -> Self {
		Self {
			parked: Vec::new(),
			pumps: Vec::new(),
			mode,
			owner_cap,
			own_resource_ids: None,
		}
	}

	pub(crate) fn peer(peer: Arc<dyn DynPeer>) -> Self {
		Self::peer_scoped(peer, None)
	}

	pub(crate) fn peer_scoped(peer: Arc<dyn DynPeer>, owner_cap: Option<CapId>) -> Self {
		Self::new(
			EncodeMode::Peer {
				peer,
				send_tokens: Vec::new(),
			},
			owner_cap,
		)
	}

	pub(crate) fn local() -> Self {
		Self::new(EncodeMode::Local { caps: Vec::new() }, None)
	}

	#[cfg(test)]
	pub(crate) fn detached(destination: Vec<u8>) -> Self {
		Self::new(EncodeMode::Detached { destination }, None)
	}

	pub(crate) fn owner_cap(&self) -> Option<CapId> {
		self.owner_cap
	}

	pub(crate) fn encode<X: Into<pds::LinkError>>(
		self,
		serialize: impl FnOnce(&mut EncodeOutput) -> Result<(), X>,
	) -> (pds::LinkResult<Vec<u8>>, Collected) {
		let mut output = pds::Output::with_sink(self);
		let result = serialize(&mut output).map_err(Into::into);
		let collected = output.sink_mut().collect();
		(result.map(|()| output.into_inner()), collected)
	}

	pub(crate) fn sub_encode<X: Into<pds::LinkError>>(
		&mut self,
		serialize: impl FnOnce(&mut EncodeOutput) -> Result<(), X>,
	) -> pds::LinkResult<Vec<u8>> {
		let owned = std::mem::replace(self, Self::local());
		let mut sub = pds::Output::with_sink(owned);
		let res = serialize(&mut sub).map_err(Into::into);
		*self = std::mem::replace(sub.sink_mut(), Self::local());
		res.map(|()| sub.into_inner())
	}

	fn collect(&mut self) -> Collected {
		let (local_caps, send_tokens) = match &mut self.mode {
			EncodeMode::Peer { send_tokens, .. } => (Vec::new(), std::mem::take(send_tokens)),
			EncodeMode::Local { caps } => (std::mem::take(caps), Vec::new()),
			#[cfg(test)]
			EncodeMode::Detached { .. } => (Vec::new(), Vec::new()),
		};
		Collected {
			parked: std::mem::take(&mut self.parked),
			pumps: std::mem::take(&mut self.pumps),
			local_caps,
			send_tokens,
		}
	}

	pub(crate) fn park(&mut self, id: ResourceId, cleanup: Cleanup) {
		self.parked.push((id, cleanup));
	}

	pub(crate) fn resource_ids(&mut self) -> &Arc<ResourceIds> {
		match &self.mode {
			EncodeMode::Peer { peer, .. } => peer.resource_ids(),
			_ => self.own_resource_ids.get_or_insert_with(Arc::default),
		}
	}


	pub(crate) fn encode_peer(&self) -> Option<&Arc<dyn DynPeer>> {
		match &self.mode {
			EncodeMode::Peer { peer, .. } => Some(peer),
			_ => None,
		}
	}

	pub(crate) fn push_local_cap(&mut self, handle: CapHandle) -> Option<u32> {
		let EncodeMode::Local { caps } = &mut self.mode else {
			return None;
		};
		let idx = caps.len() as u32;
		caps.push(handle);
		Some(idx)
	}

	pub(crate) fn push_send_token(&mut self, token: AnchorSendToken) {
		if let EncodeMode::Peer { send_tokens, .. } = &mut self.mode {
			send_tokens.push(token);
		}
	}

	pub(crate) fn destination(&self) -> Option<&[u8]> {
		match &self.mode {
			EncodeMode::Peer { peer, .. } => Some(peer.peer_bytes()),
			EncodeMode::Local { .. } => None,
			#[cfg(test)]
			EncodeMode::Detached { destination } => Some(destination),
		}
	}
}

impl EncodeSink for EncodeContext {
	fn encode_context(&mut self) -> &mut EncodeContext {
		self
	}
}

#[derive(Clone)]
pub(crate) enum DecodeMode {
	Peer(Arc<dyn DynPeer>),
	Local(Arc<[CapHandle]>),
}

#[derive(Clone)]
pub struct DecodeContext(DecodeMode);

impl DecodeContext {
	pub(crate) fn peer(peer: Arc<dyn DynPeer>) -> Self {
		Self(DecodeMode::Peer(peer))
	}

	pub(crate) fn local(caps: &[CapHandle]) -> Self {
		Self(DecodeMode::Local(caps.into()))
	}

	pub(crate) fn decode<T, X: Into<pds::LinkError>>(
		self,
		body: &Bytes,
		decode: impl FnOnce(&mut DecodeInput) -> Result<T, X>,
	) -> pds::LinkResult<T> {
		let mut input = pds::Input::over(DecodeBytes {
			bytes: body.clone(),
			context: self,
		});
		let value = decode(&mut input).map_err(Into::into)?;
		if input.remaining() != 0 {
			return Err(pds::LinkError::from(crate::pds::TrailingBytes {}));
		}
		Ok(value)
	}

	pub(crate) fn decode_peer(&self) -> Option<&Arc<dyn DynPeer>> {
		match &self.0 {
			DecodeMode::Peer(peer) => Some(peer),
			DecodeMode::Local(_) => None,
		}
	}

	pub(crate) fn mode(&self) -> &DecodeMode {
		&self.0
	}
}

pub struct DecodeBytes {
	bytes: Bytes,
	context: DecodeContext,
}

impl pds::Backing<'static> for DecodeBytes {
	type Slice = Bytes;
	fn bytes(&self) -> &[u8] {
		&self.bytes
	}
	fn slice(&self, start: usize, end: usize) -> Bytes {
		self.bytes.slice(start..end)
	}
	fn of(&self, slice: Bytes) -> Self {
		Self {
			bytes: slice,
			context: self.context.clone(),
		}
	}
}

impl DecodeBacking for DecodeBytes {
	fn decode_context(&self) -> &DecodeContext {
		&self.context
	}
}
