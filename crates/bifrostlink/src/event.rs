use std::sync::Arc;

use crate::{
	connection::{ConnectionEnding, ConnectionMessage},
	outbox::Outbox,
	packet::OutgoingMessage,
	resource::ResourceId,
};

pub enum RootEvent<Address> {
	ConnectionMessage(ConnectionMessage<Address>),
	ConnectionEnding(ConnectionEnding<Address>),

	OutgoingMessage(OutgoingMessage<Address>),

	NotifyConnectionWaiters(Address),

	IndexDrained {
		outbox: Arc<Outbox<Address>>,
		index: u16,
	},

	PipeForget(ResourceId),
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
