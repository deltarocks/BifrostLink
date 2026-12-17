use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Mutex;

use bytes::Bytes;
use tokio::sync::{Notify, oneshot};

use crate::link::{LinkTable, PEER};
use crate::packet;

pub(crate) type Flow = u64;
pub(crate) type Barrier = oneshot::Receiver<()>;

pub(crate) const FLOW_HIGH: usize = 64 << 10;
pub(crate) const BULK_HIGH: usize = 1 << 20;
pub(crate) const CONTROL_HIGH: usize = 4 << 20;

pub(crate) fn flow_of(value: impl Hash) -> Flow {
	let mut hasher = DefaultHasher::new();
	value.hash(&mut hasher);
	hasher.finish()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
	Control,
	Bulk(Flow),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BulkPush {
	Pushed,
	Full,
	Closed,
	Unroutable,
}

pub(crate) enum Addressing<'a, Address> {
	Link,
	Local(&'a Address),
	Transit {
		sender: &'a Address,
		receiver: &'a Address,
	},
}

struct FlowQueue {
	flow: Flow,
	queue: VecDeque<(u64, Bytes)>,
	bytes: usize,
}

struct State<Address> {
	control: VecDeque<(u64, Bytes)>,
	control_bytes: usize,
	flows: VecDeque<FlowQueue>,
	bulk_bytes: usize,
	closed: bool,
	overflowed: bool,
	pushed: u64,
	barriers: Vec<(u64, oneshot::Sender<()>)>,
	table: LinkTable<Address>,
}

impl<Address> State<Address> {
	fn flow_bytes(&self, flow: Flow) -> usize {
		self.flows
			.iter()
			.find(|f| f.flow == flow)
			.map_or(0, |f| f.bytes)
	}

	fn sequence(&mut self) -> u64 {
		let sequence = self.pushed;
		self.pushed += 1;
		sequence
	}

	fn push_bulk(&mut self, flow: Flow, message: Bytes) {
		self.bulk_bytes += message.len();
		let index = match self.flows.iter().position(|f| f.flow == flow) {
			Some(index) => index,
			None => {
				self.flows.push_back(FlowQueue {
					flow,
					queue: VecDeque::new(),
					bytes: 0,
				});
				self.flows.len() - 1
			}
		};
		let sequence = self.sequence();
		let queue = &mut self.flows[index];
		queue.bytes += message.len();
		queue.queue.push_back((sequence, message));
	}

	fn writable(&self, flow: Flow) -> bool {
		!self.closed && self.bulk_bytes < BULK_HIGH && self.flow_bytes(flow) < FLOW_HIGH
	}

	fn oldest(&self) -> Option<u64> {
		let control = self.control.front().map(|(sequence, _)| *sequence);
		let bulk = self
			.flows
			.iter()
			.filter_map(|flow| flow.queue.front().map(|(sequence, _)| *sequence));
		control.into_iter().chain(bulk).min()
	}

	fn barrier(&mut self) -> Barrier {
		let (passed, barrier) = oneshot::channel();
		let at = self.pushed;
		if self.oldest().is_some_and(|oldest| oldest < at) {
			self.barriers.push((at, passed));
		} else {
			let _ = passed.send(());
		}
		barrier
	}

	fn pass_barriers(&mut self) {
		if self.barriers.is_empty() {
			return;
		}
		let oldest = self.oldest().unwrap_or(u64::MAX);
		let (passed, waiting) = std::mem::take(&mut self.barriers)
			.into_iter()
			.partition(|(at, _)| *at <= oldest);
		self.barriers = waiting;
		for (_, barrier) in passed {
			let _ = barrier.send(());
		}
	}

	fn close(&mut self) {
		self.closed = true;
		self.control.clear();
		self.control_bytes = 0;
		self.flows.clear();
		self.bulk_bytes = 0;
		self.barriers.clear();
	}
}

pub(crate) struct Outbox<Address> {
	peer: Address,
	state: Mutex<State<Address>>,
	ready: Notify,
	budget: Notify,
	closing: Notify,
}

impl<Address> std::fmt::Debug for Outbox<Address> {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("Outbox").finish_non_exhaustive()
	}
}

impl<Address> Outbox<Address>
where
	Address: Clone + Hash + Eq,
{
	pub(crate) fn new(peer: Address, capacity: u16) -> Self {
		Self {
			peer,
			state: Mutex::new(State {
				control: VecDeque::new(),
				control_bytes: 0,
				flows: VecDeque::new(),
				bulk_bytes: 0,
				closed: false,
				overflowed: false,
				pushed: 0,
				barriers: Vec::new(),
				table: LinkTable::new(capacity),
			}),
			ready: Notify::new(),
			budget: Notify::new(),
			closing: Notify::new(),
		}
	}

	fn stamp(
		&self,
		state: &State<Address>,
		message: Bytes,
		addressing: Addressing<'_, Address>,
	) -> Result<Bytes, Bytes> {
		let via = |to: &Address| {
			if *to == self.peer {
				Some(PEER)
			} else {
				state.table.via(to)
			}
		};
		let indexes = match addressing {
			Addressing::Link => return Ok(message),
			Addressing::Local(to) => via(to).map(|receiver| (PEER, receiver)),
			Addressing::Transit { sender, receiver } => {
				state.table.assigned(sender).zip(via(receiver))
			}
		};
		let Some((sender, receiver)) = indexes else {
			return Err(message);
		};
		let Ok(slots) = packet::slots(&message) else {
			return Err(message);
		};
		Ok(packet::stamp(message, slots, sender, receiver))
	}

	pub(crate) fn push(&self, message: Bytes, lane: Lane) -> Result<(), Bytes> {
		self.route(message, Addressing::Link, lane)
	}

	pub(crate) fn route(
		&self,
		message: Bytes,
		addressing: Addressing<'_, Address>,
		lane: Lane,
	) -> Result<(), Bytes> {
		{
			let mut state = self.state.lock().expect("not poisoned");
			if state.closed {
				return Err(message);
			}
			let message = self.stamp(&state, message, addressing)?;
			match lane {
				Lane::Control => {
					if state.control_bytes > 0 && state.control_bytes + message.len() > CONTROL_HIGH
					{
						state.overflowed = true;
						state.close();
						drop(state);
						self.closed_wakeups();
						return Err(message);
					}
					state.control_bytes += message.len();
					let sequence = state.sequence();
					state.control.push_back((sequence, message));
				}
				Lane::Bulk(flow) => state.push_bulk(flow, message),
			}
		}
		self.ready.notify_one();
		Ok(())
	}

	#[cfg(test)]
	pub(crate) fn try_push_bulk(&self, flow: Flow, message: Bytes) -> BulkPush {
		self.try_route_bulk(flow, message, Addressing::Link)
	}

	pub(crate) fn try_route_bulk(
		&self,
		flow: Flow,
		message: Bytes,
		addressing: Addressing<'_, Address>,
	) -> BulkPush {
		{
			let mut state = self.state.lock().expect("not poisoned");
			if state.closed {
				return BulkPush::Closed;
			}
			if !state.writable(flow) {
				return BulkPush::Full;
			}
			let Ok(message) = self.stamp(&state, message, addressing) else {
				return BulkPush::Unroutable;
			};
			state.push_bulk(flow, message);
		}
		self.ready.notify_one();
		BulkPush::Pushed
	}

	pub(crate) fn assign(&self, to: Address) -> Option<u16> {
		self.state.lock().expect("not poisoned").table.assign(to)
	}

	pub(crate) fn assigned(&self, to: &Address) -> Option<u16> {
		self.state.lock().expect("not poisoned").table.assigned(to)
	}

	pub(crate) fn withdraw(&self, to: &Address) -> Option<(u16, Barrier)> {
		let mut state = self.state.lock().expect("not poisoned");
		let index = state.table.withdraw(to)?;
		Some((index, state.barrier()))
	}

	pub(crate) fn release(&self, index: u16) -> Option<(Address, u16)> {
		self.state
			.lock()
			.expect("not poisoned")
			.table
			.release(index)
	}

	pub(crate) fn addressed(&self, index: u16) -> Option<Address> {
		let state = self.state.lock().expect("not poisoned");
		state.table.addressed(index).cloned()
	}

	pub(crate) fn learn(&self, index: u16, to: Address) -> bool {
		self.state
			.lock()
			.expect("not poisoned")
			.table
			.learn(index, to)
	}

	#[cfg(test)]
	pub(crate) fn table_state(&self) -> crate::link::TableState<Address> {
		self.state.lock().expect("not poisoned").table.state()
	}

	pub(crate) fn learned(&self, index: u16) -> Option<Address> {
		let state = self.state.lock().expect("not poisoned");
		state.table.learned(index).cloned()
	}

	pub(crate) fn forget(&self, index: u16) -> (Option<Address>, Barrier) {
		let mut state = self.state.lock().expect("not poisoned");
		(state.table.forget(index), state.barrier())
	}
}

impl<Address> Outbox<Address> {
	pub(crate) fn bulk_writable(&self, flow: Flow) -> bool {
		self.state.lock().expect("not poisoned").writable(flow)
	}

	pub(crate) async fn budget_freed(&self, flow: Flow) {
		let freed = self.budget.notified();
		tokio::pin!(freed);
		freed.as_mut().enable();
		if self.bulk_writable(flow) || self.is_closed() {
			return;
		}
		freed.await
	}

	#[cfg(all(test, madsim))]
	pub(crate) fn bulk_bytes(&self) -> usize {
		self.state.lock().expect("not poisoned").bulk_bytes
	}

	pub(crate) fn is_closed(&self) -> bool {
		self.state.lock().expect("not poisoned").closed
	}

	pub(crate) fn overflowed(&self) -> bool {
		self.state.lock().expect("not poisoned").overflowed
	}

	pub(crate) async fn closed(&self) {
		let closing = self.closing.notified();
		tokio::pin!(closing);
		closing.as_mut().enable();
		if self.is_closed() {
			return;
		}
		closing.await
	}

	fn closed_wakeups(&self) {
		self.ready.notify_one();
		self.budget.notify_waiters();
		self.closing.notify_waiters();
	}

	pub(crate) fn close(&self) {
		self.state.lock().expect("not poisoned").close();
		self.closed_wakeups();
	}

	fn pop(&self) -> Option<Option<Bytes>> {
		let mut state = self.state.lock().expect("not poisoned");
		if let Some((_, message)) = state.control.pop_front() {
			state.control_bytes -= message.len();
			state.pass_barriers();
			return Some(Some(message));
		}
		if let Some(mut flow) = state.flows.pop_front() {
			let (_, message) = flow.queue.pop_front().expect("queued flows hold data");
			let freed = flow.bytes >= FLOW_HIGH || state.bulk_bytes >= BULK_HIGH;
			flow.bytes -= message.len();
			state.bulk_bytes -= message.len();
			let freed = freed && flow.bytes < FLOW_HIGH && state.bulk_bytes < BULK_HIGH;
			if !flow.queue.is_empty() {
				state.flows.push_back(flow);
			}
			state.pass_barriers();
			drop(state);
			if freed {
				self.budget.notify_waiters();
			}
			return Some(Some(message));
		}
		state.closed.then_some(None)
	}

	pub(crate) async fn next(&self) -> Option<Bytes> {
		loop {
			let ready = self.ready.notified();
			if let Some(next) = self.pop() {
				return next;
			}
			ready.await;
		}
	}
}

#[cfg(test)]
mod tests {
	#[cfg(madsim)]
	use std::sync::Arc;
	#[cfg(madsim)]
	use std::time::Duration;

	use bytes::Bytes;

	use super::{Addressing, BulkPush, Lane, Outbox};
	#[cfg(madsim)]
	use super::{CONTROL_HIGH, FLOW_HIGH};
	use crate::generated::TrackPromise;
	use crate::link::CAPACITY;
	#[cfg(madsim)]
	use crate::testing::time::timeout;

	fn msg(tag: &str) -> Bytes {
		Bytes::copy_from_slice(tag.as_bytes())
	}

	#[tokio::test]
	async fn control_goes_first_and_flows_take_turns() {
		let outbox = Outbox::new(0u32, CAPACITY);
		for tag in ["x1", "x2", "x3"] {
			outbox.push(msg(tag), Lane::Bulk(1)).unwrap();
		}
		for tag in ["y1", "y2"] {
			outbox.push(msg(tag), Lane::Bulk(2)).unwrap();
		}
		outbox.push(msg("a"), Lane::Control).unwrap();
		outbox.push(msg("b"), Lane::Control).unwrap();
		let mut got = Vec::new();
		for _ in 0..7 {
			got.push(outbox.next().await.unwrap());
		}
		assert_eq!(got, ["a", "b", "x1", "y1", "x2", "y2", "x3"].map(msg));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn each_flow_has_its_own_budget() {
		let outbox = Arc::new(Outbox::new(0u32, CAPACITY));
		let chunk = Bytes::from(vec![0u8; 16 << 10]);
		let mut pushed = 0;
		while outbox.try_push_bulk(1, chunk.clone()) == BulkPush::Pushed {
			pushed += 1;
		}
		assert_eq!(pushed, FLOW_HIGH / chunk.len());
		assert!(!outbox.bulk_writable(1));
		assert!(outbox.bulk_writable(2), "another flow still has room");
		let waiter = tokio::spawn({
			let outbox = outbox.clone();
			async move { outbox.budget_freed(1).await }
		});
		tokio::task::yield_now().await;
		assert!(!waiter.is_finished());
		outbox.next().await.unwrap();
		timeout(Duration::from_secs(1), waiter)
			.await
			.expect("budget freed")
			.unwrap();
		assert!(outbox.bulk_writable(1));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn control_overflow_closes() {
		let outbox = Arc::new(Outbox::new(0u32, CAPACITY));
		outbox
			.push(Bytes::from(vec![0u8; CONTROL_HIGH + 1]), Lane::Control)
			.expect("a single large message fits an empty lane");
		assert_eq!(outbox.next().await.unwrap().len(), CONTROL_HIGH + 1);
		let closed = tokio::spawn({
			let outbox = outbox.clone();
			async move { outbox.closed().await }
		});
		let chunk = Bytes::from(vec![0u8; 64 << 10]);
		let mut pushed = 0;
		while outbox.push(chunk.clone(), Lane::Control).is_ok() {
			pushed += 1;
		}
		assert_eq!(pushed, CONTROL_HIGH / chunk.len());
		assert!(outbox.is_closed() && outbox.overflowed());
		timeout(Duration::from_secs(1), closed)
			.await
			.expect("closed() woke up")
			.unwrap();
		assert_eq!(outbox.next().await, None);
	}

	fn addressed(to: u32) -> Bytes {
		crate::packet::request(
			&to,
			&crate::peer::CallTarget::Service(0xdead_beef),
			0,
			None,
			false,
			TrackPromise::No,
			b"x",
		)
		.message
	}

	#[tokio::test]
	async fn withdrawn_index_waits_for_queued_messages() {
		let outbox = Outbox::new(2u32, 1);
		assert_eq!(outbox.assign(10), Some(1));
		let transit = Addressing::Transit {
			sender: &10,
			receiver: &2,
		};
		outbox
			.route(addressed(2), transit, Lane::Bulk(7))
			.expect("routable");
		let (index, mut flushed) = outbox.withdraw(&10).expect("assigned");
		assert_eq!(index, 1);
		assert!(
			flushed.try_recv().is_err(),
			"a stamped message is still queued"
		);
		assert_eq!(outbox.assign(20), None);
		outbox.push(msg("later"), Lane::Control).unwrap();
		assert_eq!(outbox.next().await.unwrap(), msg("later"));
		assert!(
			flushed.try_recv().is_err(),
			"control overtook the stale message"
		);
		let stale = outbox.next().await.unwrap();
		let header = crate::packet::decode(&stale).unwrap();
		assert_eq!(crate::packet::indexes(&header), (1, 0));
		assert!(flushed.try_recv().is_ok());
		assert_eq!(outbox.release(1), Some((20, 1)));
	}

	#[tokio::test]
	async fn transit_is_stamped_in_place() {
		let outbox = Outbox::new(2u32, CAPACITY);
		assert_eq!(outbox.assign(10), Some(1));
		assert!(outbox.learn(5, 30));
		let message = addressed(30);
		let buffer = message.as_ptr();
		let transit = Addressing::Transit {
			sender: &10,
			receiver: &30,
		};
		outbox.route(message, transit, Lane::Control).unwrap();
		let sent = outbox.next().await.unwrap();
		assert_eq!(sent.as_ptr(), buffer, "the packet was not copied");
		let header = crate::packet::decode(&sent).unwrap();
		assert_eq!(crate::packet::indexes(&header), (1, 5));
	}

	#[tokio::test]
	async fn barrier_on_an_idle_outbox_passes_at_once() {
		let outbox = Outbox::new(2u32, CAPACITY);
		assert!(outbox.learn(5, 30));
		let (forgotten, mut flushed) = outbox.forget(5);
		assert_eq!(forgotten, Some(30));
		assert!(flushed.try_recv().is_ok());
	}

	#[tokio::test]
	async fn closing_abandons_barriers() {
		let outbox = Outbox::new(2u32, CAPACITY);
		outbox.push(msg("queued"), Lane::Bulk(1)).unwrap();
		let (_, mut flushed) = outbox.forget(5);
		outbox.close();
		assert!(matches!(
			flushed.try_recv(),
			Err(tokio::sync::oneshot::error::TryRecvError::Closed)
		));
	}

	#[tokio::test]
	async fn unknown_destination_is_not_queued() {
		let outbox = Outbox::new(2u32, CAPACITY);
		let local = addressed(30);
		assert!(
			outbox
				.route(local.clone(), Addressing::Local(&30), Lane::Control)
				.is_err()
		);
		assert!(outbox.learn(5, 30));
		outbox
			.route(local, Addressing::Local(&30), Lane::Control)
			.unwrap();
		let sent = outbox.next().await.unwrap();
		let header = crate::packet::decode(&sent).unwrap();
		assert_eq!(crate::packet::indexes(&header), (0, 5));
		let transit = Addressing::Transit {
			sender: &40,
			receiver: &30,
		};
		assert_eq!(
			outbox.try_route_bulk(1, addressed(30), transit),
			BulkPush::Unroutable
		);
	}

	#[tokio::test]
	async fn close_ends_the_stream() {
		let outbox = Outbox::new(0u32, CAPACITY);
		outbox.push(msg("a"), Lane::Control).unwrap();
		outbox.close();
		assert_eq!(outbox.next().await, None);
		assert!(outbox.push(msg("b"), Lane::Control).is_err());
		assert_eq!(outbox.try_push_bulk(1, msg("c")), BulkPush::Closed);
	}
}
