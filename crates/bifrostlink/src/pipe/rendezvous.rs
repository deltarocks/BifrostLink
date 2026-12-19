use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::generated::{PipeHandle, ResourceId};
use crate::{AddressT, decode_address, encode_address, pds};

pub(crate) const RENDEZVOUS: &str = "rendezvous";

pub(crate) type Token = [u8; 16];

const LOST_GRANT_GRACE: Duration = Duration::from_secs(120);

pub(crate) fn token(bytes: &[u8]) -> pds::LinkResult<Token> {
	bytes.try_into().map_err(|_| pds::LinkError::from(crate::pds::InvalidRendezvous {}))
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Ticket<A> {
	pub(crate) rendezvous: A,
	pub(crate) token: Token,
	pub(crate) offerer: bool,
}

impl<A: AddressT> Ticket<A> {
	pub(crate) fn encode(&self) -> Vec<u8> {
		let mut out = Vec::with_capacity(17);
		out.push(u8::from(self.offerer));
		out.extend_from_slice(&self.token);
		out.extend_from_slice(&encode_address(&self.rendezvous));
		out
	}

	pub(crate) fn decode(bytes: &[u8]) -> pds::LinkResult<Self> {
		let (head, rendezvous) = bytes.split_at_checked(17).ok_or(pds::LinkError::from(crate::pds::InvalidRendezvous {}))?;
		let offerer = match head[0] {
			0 => false,
			1 => true,
			_ => return Err(pds::LinkError::from(crate::pds::InvalidRendezvous {})),
		};
		Ok(Self {
			rendezvous: decode_address(rendezvous)?,
			token: token(&head[1..])?,
			offerer,
		})
	}
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Message<A> {
	Join {
		token: Token,
		offerer: bool,
	},
	Joined {
		token: Token,
		offerer: bool,
		peer: A,
		handle: Option<PipeHandle>,
	},
	JoinFailed {
		token: Token,
		offerer: bool,
		error: String,
	},
	Offer {
		token: Token,
		handle: PipeHandle,
	},
	Leave {
		token: Token,
		offerer: bool,
	},
	Release {
		id: ResourceId,
	},
}

#[derive(Debug, PartialEq)]
enum Side<A> {
	Unclaimed { holder: Option<A> },
	Joined(A),
}

#[derive(Debug)]
struct Pending<A> {
	offerer: Side<A>,
	connector: Side<A>,
}

impl<A> Pending<A> {
	fn side(&mut self, offerer: bool) -> &mut Side<A> {
		if offerer {
			&mut self.offerer
		} else {
			&mut self.connector
		}
	}
}

pub(crate) struct Broker<A> {
	pending: HashMap<Token, Pending<A>>,
	grants: HashSet<(A, A, ResourceId)>,
	lost: HashMap<A, Instant>,
}

impl<A: AddressT> Broker<A> {
	pub(crate) fn new() -> Self {
		Self {
			pending: HashMap::new(),
			grants: HashSet::new(),
			lost: HashMap::new(),
		}
	}

	pub(crate) fn create(&mut self, token: Token) {
		self.pending.insert(
			token,
			Pending {
				offerer: Side::Unclaimed { holder: None },
				connector: Side::Unclaimed { holder: None },
			},
		);
	}

	pub(crate) fn sent(&mut self, token: Token, offerer: bool, holder: A) {
		if let Some(pending) = self.pending.get_mut(&token)
			&& let Side::Unclaimed { holder: known } = pending.side(offerer)
		{
			*known = Some(holder);
		}
	}

	fn fail(pending: Pending<A>, token: Token, error: &str, out: &mut Vec<(A, Message<A>)>) {
		for (offerer, side) in [(true, pending.offerer), (false, pending.connector)] {
			if let Side::Joined(to) = side {
				out.push((
					to,
					Message::JoinFailed {
						token,
						offerer,
						error: error.to_owned(),
					},
				));
			}
		}
	}

	#[must_use]
	pub(crate) fn join(&mut self, from: A, token: Token, offerer: bool) -> Vec<(A, Message<A>)> {
		let mut out = Vec::new();
		let refuse = |error: &str| {
			vec![(
				from.clone(),
				Message::JoinFailed {
					token,
					offerer,
					error: error.to_owned(),
				},
			)]
		};
		let Some(pending) = self.pending.get_mut(&token) else {
			return refuse("no such pipe, or its other end is gone");
		};
		if matches!(pending.side(offerer), Side::Joined(_)) {
			return refuse("this pipe end is already connected");
		}
		*pending.side(offerer) = Side::Joined(from.clone());
		let (Side::Joined(first), Side::Joined(second)) = (&pending.offerer, &pending.connector)
		else {
			return out;
		};
		out.push((
			first.clone(),
			Message::Joined {
				token,
				offerer: true,
				peer: second.clone(),
				handle: None,
			},
		));
		if first == second {
			out.push((
				second.clone(),
				Message::Joined {
					token,
					offerer: false,
					peer: first.clone(),
					handle: None,
				},
			));
			self.pending.remove(&token);
		}
		out
	}

	#[must_use]
	pub(crate) fn offer(
		&mut self,
		from: &A,
		token: Token,
		handle: PipeHandle,
	) -> Vec<(A, Message<A>)> {
		let paired = matches!(
			self.pending.get(&token),
			Some(Pending {
				offerer: Side::Joined(offerer),
				connector: Side::Joined(_),
			}) if offerer == from
		);
		if !paired {
			return Vec::new();
		}
		let Some(Pending {
			connector: Side::Joined(connector),
			..
		}) = self.pending.remove(&token)
		else {
			return Vec::new();
		};
		self.grants
			.insert((from.clone(), connector.clone(), handle.id));
		vec![(
			connector,
			Message::Joined {
				token,
				offerer: false,
				peer: from.clone(),
				handle: Some(handle),
			},
		)]
	}

	#[must_use]
	pub(crate) fn leave(&mut self, from: &A, token: Token, offerer: bool) -> Vec<(A, Message<A>)> {
		let mut out = Vec::new();
		let Some(pending) = self.pending.get_mut(&token) else {
			return out;
		};
		match pending.side(offerer) {
			Side::Joined(holder) if holder != from => return out,
			side => *side = Side::Unclaimed { holder: None },
		}
		if let Some(pending) = self.pending.remove(&token) {
			Self::fail(
				pending,
				token,
				"the other end of the pipe was dropped",
				&mut out,
			);
		}
		out
	}

	pub(crate) fn release(&mut self, from: &A, id: ResourceId) {
		self.grants
			.retain(|(offerer, _, granted)| !(offerer == from && *granted == id));
	}

	fn purge(&mut self, now: Instant) {
		let gone: HashSet<A> = self
			.lost
			.iter()
			.filter(|(_, since)| now >= **since + LOST_GRANT_GRACE)
			.map(|(node, _)| node.clone())
			.collect();
		if gone.is_empty() {
			return;
		}
		self.lost.retain(|node, _| !gone.contains(node));
		self.grants
			.retain(|(offerer, connector, _)| !gone.contains(offerer) && !gone.contains(connector));
	}

	pub(crate) fn reachable(&mut self, node: &A, now: Instant) {
		self.lost.remove(node);
		self.purge(now);
	}

	#[must_use]
	pub(crate) fn unreachable(&mut self, node: &A, now: Instant) -> Vec<(A, Message<A>)> {
		let mut out = Vec::new();
		self.lost.entry(node.clone()).or_insert(now);
		self.purge(now);
		let held = |side: &Side<A>| match side {
			Side::Unclaimed { holder } => holder.as_ref() == Some(node),
			Side::Joined(holder) => holder == node,
		};
		let lost: Vec<Token> = self
			.pending
			.iter()
			.filter(|(_, pending)| held(&pending.offerer) || held(&pending.connector))
			.map(|(token, _)| *token)
			.collect();
		for token in lost {
			if let Some(mut pending) = self.pending.remove(&token) {
				for side in [&mut pending.offerer, &mut pending.connector] {
					if held(side) {
						*side = Side::Unclaimed { holder: None };
					}
				}
				Self::fail(
					pending,
					token,
					"the other end of the pipe became unreachable",
					&mut out,
				);
			}
		}
		out
	}

	pub(crate) fn allows(&self, offerer: &A, connector: &A, id: ResourceId) -> bool {
		self.grants
			.contains(&(offerer.clone(), connector.clone(), id))
	}

	#[cfg(all(test, madsim))]
	pub(crate) fn revoke(&mut self) {
		self.grants.clear();
	}

	#[cfg(test)]
	pub(crate) fn is_empty(&self) -> bool {
		self.pending.is_empty() && self.grants.is_empty()
	}
}

#[cfg(test)]
mod tests {
	use super::{Broker, LOST_GRANT_GRACE, Message, Ticket, Token};
	use crate::generated::{PipeHandle, ResourceId};
	use crate::testing::clock::base;

	const TOKEN: Token = [7; 16];

	fn handle(id: u64) -> PipeHandle {
		let id = ResourceId(id);
		PipeHandle {
			id,
			hint: "test".to_owned(),
			candidates: Vec::new(),
		}
	}

	fn joined(offerer: bool, peer: u32, handle: Option<PipeHandle>) -> Message<u32> {
		Message::Joined {
			token: TOKEN,
			offerer,
			peer,
			handle,
		}
	}

	fn failed(out: &[(u32, Message<u32>)], to: u32, offerer: bool) -> bool {
		matches!(
			out,
			[(node, Message::JoinFailed { offerer: side, .. })] if *node == to && *side == offerer
		)
	}

	#[test]
	fn ticket_round_trips() {
		let ticket = Ticket {
			rendezvous: 42u32,
			token: TOKEN,
			offerer: true,
		};
		assert_eq!(Ticket::decode(&ticket.encode()).expect("decoded"), ticket);
		assert!(Ticket::<u32>::decode(&[1; 5]).is_err());
	}

	#[test]
	fn both_sides_meet_and_the_grant_follows_the_offer() {
		let mut broker = Broker::<u32>::new();
		broker.create(TOKEN);
		assert!(broker.join(2, TOKEN, false).is_empty());
		assert_eq!(broker.join(1, TOKEN, true), [(1, joined(true, 2, None))]);
		assert!(!broker.allows(&1, &2, ResourceId(5)));
		assert_eq!(
			broker.offer(&1, TOKEN, handle(5)),
			[(2, joined(false, 1, Some(handle(5))))]
		);
		assert!(broker.allows(&1, &2, ResourceId(5)));
		assert!(!broker.allows(&2, &1, ResourceId(5)));
		assert!(!broker.allows(&1, &2, ResourceId(6)));
		assert!(!broker.allows(&1, &3, ResourceId(5)));
		broker.release(&2, ResourceId(5));
		assert!(broker.allows(&1, &2, ResourceId(5)));
		broker.release(&1, ResourceId(5));
		assert!(broker.is_empty());
	}

	#[test]
	fn an_offer_from_anyone_else_is_ignored() {
		let mut broker = Broker::<u32>::new();
		broker.create(TOKEN);
		let _ = broker.join(1, TOKEN, true);
		assert!(broker.offer(&1, TOKEN, handle(5)).is_empty());
		let _ = broker.join(2, TOKEN, false);
		assert!(broker.offer(&3, TOKEN, handle(5)).is_empty());
		assert!(broker.offer(&2, TOKEN, handle(5)).is_empty());
		assert!(!broker.allows(&3, &2, ResourceId(5)));
	}

	#[test]
	fn one_holder_of_both_ends_is_told_twice() {
		let mut broker = Broker::<u32>::new();
		broker.create(TOKEN);
		assert!(broker.join(1, TOKEN, true).is_empty());
		assert_eq!(
			broker.join(1, TOKEN, false),
			[(1, joined(true, 1, None)), (1, joined(false, 1, None))]
		);
		assert!(broker.is_empty());
	}

	#[test]
	fn a_side_joins_once() {
		let mut broker = Broker::<u32>::new();
		broker.create(TOKEN);
		let _ = broker.join(1, TOKEN, true);
		assert!(failed(&broker.join(3, TOKEN, true), 3, true));
		assert!(failed(&broker.join(3, [9; 16], true), 3, true));
	}

	#[test]
	fn leaving_fails_the_waiting_side() {
		let mut broker = Broker::<u32>::new();
		broker.create(TOKEN);
		let _ = broker.join(1, TOKEN, true);
		assert!(broker.leave(&3, TOKEN, true).is_empty());
		assert!(failed(&broker.leave(&2, TOKEN, false), 1, true));
		assert!(broker.is_empty());
		assert!(failed(&broker.join(2, TOKEN, false), 2, false));
	}

	#[test]
	fn an_unreachable_holder_fails_the_waiting_side() {
		let mut broker = Broker::<u32>::new();
		broker.create(TOKEN);
		broker.sent(TOKEN, false, 2);
		let _ = broker.join(1, TOKEN, true);
		let now = base();
		assert!(broker.unreachable(&9, now).is_empty());
		assert!(failed(&broker.unreachable(&2, now), 1, true));
		assert!(broker.is_empty());
	}

	#[test]
	fn grants_outlive_a_short_outage_only() {
		let paired = || {
			let mut broker = Broker::<u32>::new();
			broker.create(TOKEN);
			let _ = broker.join(1, TOKEN, true);
			let _ = broker.join(2, TOKEN, false);
			let _ = broker.offer(&1, TOKEN, handle(5));
			broker
		};
		let now = base();

		let mut broker = paired();
		assert!(broker.unreachable(&2, now).is_empty());
		assert!(broker.allows(&1, &2, ResourceId(5)));
		broker.reachable(&2, now + LOST_GRANT_GRACE * 2);
		assert!(broker.allows(&1, &2, ResourceId(5)));

		let mut broker = paired();
		assert!(broker.unreachable(&2, now).is_empty());
		assert!(broker.unreachable(&9, now + LOST_GRANT_GRACE).is_empty());
		assert!(broker.is_empty());
	}
}
