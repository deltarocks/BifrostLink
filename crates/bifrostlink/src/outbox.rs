use std::collections::VecDeque;
use std::sync::Mutex;

use bytes::Bytes;
use tokio::sync::Notify;

pub(crate) const BULK_HIGH: usize = 256 << 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
	Control,
	Bulk,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BulkPush {
	Pushed,
	Full,
	Closed,
}

#[derive(Default)]
struct State {
	control: VecDeque<Bytes>,
	bulk: VecDeque<Bytes>,
	bulk_bytes: usize,
	closed: bool,
}

#[derive(Default)]
pub(crate) struct Outbox {
	state: Mutex<State>,
	ready: Notify,
	budget: Notify,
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
				Lane::Control => state.control.push_back(message),
				Lane::Bulk => {
					state.bulk_bytes += message.len();
					state.bulk.push_back(message);
				}
			}
		}
		self.ready.notify_one();
		Ok(())
	}

	pub(crate) fn try_push_bulk(&self, message: Bytes) -> BulkPush {
		{
			let mut state = self.state.lock().expect("not poisoned");
			if state.closed {
				return BulkPush::Closed;
			}
			if state.bulk_bytes >= BULK_HIGH {
				return BulkPush::Full;
			}
			state.bulk_bytes += message.len();
			state.bulk.push_back(message);
		}
		self.ready.notify_one();
		BulkPush::Pushed
	}

	pub(crate) fn bulk_writable(&self) -> bool {
		let state = self.state.lock().expect("not poisoned");
		!state.closed && state.bulk_bytes < BULK_HIGH
	}

	pub(crate) async fn budget_freed(&self) {
		let freed = self.budget.notified();
		if self.bulk_writable() || self.is_closed() {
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

	pub(crate) fn close(&self) {
		{
			let mut state = self.state.lock().expect("not poisoned");
			state.closed = true;
			state.control.clear();
			state.bulk.clear();
			state.bulk_bytes = 0;
		}
		self.ready.notify_one();
		self.budget.notify_waiters();
	}

	fn pop(&self) -> Option<Option<Bytes>> {
		let mut state = self.state.lock().expect("not poisoned");
		if let Some(message) = state.control.pop_front() {
			return Some(Some(message));
		}
		if let Some(message) = state.bulk.pop_front() {
			let was_full = state.bulk_bytes >= BULK_HIGH;
			state.bulk_bytes -= message.len();
			if was_full && state.bulk_bytes < BULK_HIGH {
				drop(state);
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

	use super::{BulkPush, Lane, Outbox, BULK_HIGH};

	fn msg(tag: &str) -> Bytes {
		Bytes::copy_from_slice(tag.as_bytes())
	}

	#[tokio::test]
	async fn control_goes_first_and_lanes_keep_order() {
		let outbox = Outbox::default();
		for tag in ["x", "y"] {
			outbox.push(msg(tag), Lane::Bulk).unwrap();
		}
		for tag in ["a", "b"] {
			outbox.push(msg(tag), Lane::Control).unwrap();
		}
		outbox.push(msg("z"), Lane::Bulk).unwrap();
		outbox.push(msg("c"), Lane::Control).unwrap();
		let mut got = Vec::new();
		for _ in 0..6 {
			got.push(outbox.next().await.unwrap());
		}
		assert_eq!(got, ["a", "b", "c", "x", "y", "z"].map(msg));
	}

	#[tokio::test]
	async fn bulk_budget_fills_and_frees() {
		let outbox = Arc::new(Outbox::default());
		let chunk = Bytes::from(vec![0u8; 64 << 10]);
		let mut pushed = 0;
		while outbox.try_push_bulk(chunk.clone()) == BulkPush::Pushed {
			pushed += 1;
		}
		assert_eq!(pushed, BULK_HIGH / chunk.len());
		assert!(!outbox.bulk_writable());
		let waiter = tokio::spawn({
			let outbox = outbox.clone();
			async move { outbox.budget_freed().await }
		});
		tokio::task::yield_now().await;
		assert!(!waiter.is_finished());
		outbox.next().await.unwrap();
		timeout(Duration::from_secs(1), waiter)
			.await
			.expect("budget freed")
			.unwrap();
		assert!(outbox.bulk_writable());
		outbox.push(chunk.clone(), Lane::Bulk).unwrap();
		assert!(!outbox.bulk_writable());
	}

	#[tokio::test]
	async fn close_ends_the_stream() {
		let outbox = Outbox::default();
		outbox.push(msg("a"), Lane::Control).unwrap();
		outbox.close();
		assert_eq!(outbox.next().await, None);
		assert!(outbox.push(msg("b"), Lane::Control).is_err());
		assert_eq!(outbox.try_push_bulk(msg("c")), BulkPush::Closed);
	}
}
