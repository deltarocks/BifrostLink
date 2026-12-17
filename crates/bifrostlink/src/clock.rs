use std::time::Instant;

use futures::future::BoxFuture;

pub trait Clock: Send + Sync + 'static {
	fn now(&self) -> Instant;
	fn sleep_until(&self, deadline: Instant) -> BoxFuture<'static, ()>;
}

pub struct TokioClock;

impl Clock for TokioClock {
	fn now(&self) -> Instant {
		Instant::now()
	}
	fn sleep_until(&self, deadline: Instant) -> BoxFuture<'static, ()> {
		Box::pin(tokio::time::sleep_until(deadline.into()))
	}
}
