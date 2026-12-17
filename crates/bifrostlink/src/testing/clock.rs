use std::sync::OnceLock;
use std::time::Instant;

#[cfg(not(madsim))]
pub use manual::{manual_clock, settle};

pub fn base() -> Instant {
	static BASE: OnceLock<Instant> = OnceLock::new();
	*BASE.get_or_init(Instant::now)
}

#[cfg(not(madsim))]
mod manual {
	use std::sync::{Arc, Mutex};
	use std::time::Duration;
	use std::time::Instant;

	use futures::future::BoxFuture;
	use tokio::sync::oneshot;

	use super::base;
	use crate::Clock;

	struct State {
		now: Instant,
		waiters: Vec<(Instant, oneshot::Sender<()>)>,
	}

	pub struct ManualClock {
		state: Mutex<State>,
	}

	impl ManualClock {
		fn new() -> Self {
			Self {
				state: Mutex::new(State {
					now: base(),
					waiters: Vec::new(),
				}),
			}
		}

		pub fn advance(&self, by: Duration) {
			let mut state = self.state.lock().expect("not poisoned");
			state.now += by;
			let now = state.now;
			for (deadline, waiter) in std::mem::take(&mut state.waiters) {
				if deadline <= now {
					let _ = waiter.send(());
				} else if !waiter.is_closed() {
					state.waiters.push((deadline, waiter));
				}
			}
		}
	}

	impl Clock for ManualClock {
		fn now(&self) -> Instant {
			self.state.lock().expect("not poisoned").now
		}
		fn sleep_until(&self, deadline: Instant) -> BoxFuture<'static, ()> {
			let mut state = self.state.lock().expect("not poisoned");
			if deadline <= state.now {
				return Box::pin(std::future::ready(()));
			}
			let (tx, rx) = oneshot::channel();
			state.waiters.retain(|(_, waiter)| !waiter.is_closed());
			state.waiters.push((deadline, tx));
			Box::pin(async move {
				if rx.await.is_err() {
					std::future::pending::<()>().await;
				}
			})
		}
	}

	pub fn manual_clock() -> Arc<ManualClock> {
		thread_local! {
			static CLOCK: Arc<ManualClock> = Arc::new(ManualClock::new());
		}
		CLOCK.with(Arc::clone)
	}

	pub async fn settle() {
		for _ in 0..256 {
			tokio::task::yield_now().await;
		}
	}

	#[test]
	fn a_waiter_completes_once_time_is_advanced_past_its_deadline() {
		use futures::FutureExt as _;

		let clock = ManualClock::new();
		let start = clock.now();
		let mut waiter = clock.sleep_until(start + Duration::from_secs(2));
		assert!(clock.sleep_until(start).now_or_never().is_some());
		assert!((&mut waiter).now_or_never().is_none());
		clock.advance(Duration::from_secs(1));
		assert_eq!(clock.now(), start + Duration::from_secs(1));
		assert!((&mut waiter).now_or_never().is_none());
		clock.advance(Duration::from_secs(1));
		assert!((&mut waiter).now_or_never().is_some());
	}
}
