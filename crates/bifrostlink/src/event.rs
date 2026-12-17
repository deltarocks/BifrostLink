use std::sync::Arc;

use crate::{
	cap::CapId,
	connection::{ConnectionEnding, ConnectionMessage},
	generated::WireError,
	outbox::{Lane, Outbox},
	packet::{OutgoingMessage, RequestId},
	pipe::rendezvous::{Message, Token},
	resource::ResourceId,
};

pub enum RootEvent<Address> {
	ConnectionMessage(ConnectionMessage<Address>),
	ConnectionEnding(ConnectionEnding<Address>),

	OutgoingMessage(OutgoingMessage<Address>),

	OutgoingOnLane {
		out: OutgoingMessage<Address>,
		lane: Lane,
	},

	Send {
		out: OutgoingMessage<Address>,
		lane: Lane,
		rid: Option<RequestId>,
		resources: Vec<ResourceId>,
	},

	CancelRequest {
		to: Address,
		rid: RequestId,
	},

	Forget(Address),

	NotifyConnectionWaiters(Address),

	IndexDrained {
		outbox: Arc<Outbox<Address>>,
		index: u16,
	},

	PipeForget(ResourceId),

	Rendezvous {
		to: Address,
		message: Message<Address>,
	},
	EndSent {
		rendezvous: Address,
		token: Token,
		offerer: bool,
		holder: Address,
	},
	JoinDropped {
		rendezvous: Address,
		token: Token,
		offerer: bool,
	},
	PipeSettled {
		peer: Address,
		id: ResourceId,
	},
	CapRevokeExported {
		holder: Address,
		id: Option<CapId>,
		resume_id: Option<Vec<u8>>,
		reason: WireError,
	},
	GraceExpire {
		holder: Address,
		resume_id: Vec<u8>,
	},
}
macro_rules! fr {
    ($($ident:ident),+) => {$(
        impl<Address> From<$ident<Address>> for RootEvent<Address> {
            fn from(v: $ident<Address>) -> Self {
                Self::$ident(v)
            }
        }
    )+};
}

fr!(ConnectionMessage, ConnectionEnding, OutgoingMessage);
