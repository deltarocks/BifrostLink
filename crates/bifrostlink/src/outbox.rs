use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Mutex;

use bytes::Bytes;
use tokio::sync::Notify;

pub(crate) type Flow = u64;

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
}

struct FlowQueue {
	flow: Flow,
	queue: VecDeque<Bytes>,
	bytes: usize,
}

#[derive(Default)]
struct State {
	control: VecDeque<Bytes>,
	control_bytes: usize,
	flows: VecDeque<FlowQueue>,
	bulk_bytes: usize,
	closed: bool,
	overflowed: bool,
}

impl State {
	fn flow_bytes(&self, flow: Flow) -> usize {
		self.flows
			.iter()
			.find(|f| f.flow == flow)
			.map_or(0, |f| f.bytes)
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
		let queue = &mut self.flows[index];
		queue.bytes += message.len();
		queue.queue.push_back(message);
	}

	fn writable(&self, flow: Flow) -> bool {
		!self.closed && self.bulk_bytes < BULK_HIGH && self.flow_bytes(flow) < FLOW_HIGH
	}

	fn close(&mut self) {
		self.closed = true;
		self.control.clear();
		self.control_bytes = 0;
		self.flows.clear();
		self.bulk_bytes = 0;
	}
}

#[derive(Default)]
pub(crate) struct Outbox {
	state: Mutex<State>,
	ready: Notify,
	budget: Notify,
	closing: Notify,
}

impl std::fmt::Debug for Outbox {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("Outbox").finish_non_exhaustive()
	}
}

impl Outbox {
	pub(crate) fn push(&self, message: Bytes, lane: Lane) -> Result<(), Bytes> {
		{
			let mut state = self.state.lock().expect("not poisoned");
			if state.closed {
				return Err(message);
			}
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
					state.control.push_back(message);
				}
				Lane::Bulk(flow) => state.push_bulk(flow, message),
			}
		}
		self.ready.notify_one();
		Ok(())
	}

	pub(crate) fn try_push_bulk(&self, flow: Flow, message: Bytes) -> BulkPush {
		{
			let mut state = self.state.lock().expect("not poisoned");
			if state.closed {
				return BulkPush::Closed;
			}
			if !state.writable(flow) {
				return BulkPush::Full;
			}
			state.push_bulk(flow, message);
		}
		self.ready.notify_one();
		BulkPush::Pushed
	}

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

	#[cfg(test)]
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
		if let Some(message) = state.control.pop_front() {
			state.control_bytes -= message.len();
			return Some(Some(message));
		}
		if let Some(mut flow) = state.flows.pop_front() {
			let message = flow.queue.pop_front().expect("queued flows hold data");
			let freed = flow.bytes >= FLOW_HIGH || state.bulk_bytes >= BULK_HIGH;
			flow.bytes -= message.len();
			state.bulk_bytes -= message.len();
			let freed = freed && flow.bytes < FLOW_HIGH && state.bulk_bytes < BULK_HIGH;
			if !flow.queue.is_empty() {
				state.flows.push_back(flow);
			}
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
	use std::sync::Arc;
	use std::time::Duration;

	use bytes::Bytes;
	use tokio::time::timeout;

	use super::{BulkPush, CONTROL_HIGH, FLOW_HIGH, Lane, Outbox};

	fn msg(tag: &str) -> Bytes {
		Bytes::copy_from_slice(tag.as_bytes())
	}

	#[tokio::test]
	async fn control_goes_first_and_flows_take_turns() {
		let outbox = Outbox::default();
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

	#[tokio::test]
	async fn each_flow_has_its_own_budget() {
		let outbox = Arc::new(Outbox::default());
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

	#[tokio::test]
	async fn control_overflow_closes() {
		let outbox = Arc::new(Outbox::default());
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

	#[tokio::test]
	async fn close_ends_the_stream() {
		let outbox = Outbox::default();
		outbox.push(msg("a"), Lane::Control).unwrap();
		outbox.close();
		assert_eq!(outbox.next().await, None);
		assert!(outbox.push(msg("b"), Lane::Control).is_err());
		assert_eq!(outbox.try_push_bulk(1, msg("c")), BulkPush::Closed);
	}
}
