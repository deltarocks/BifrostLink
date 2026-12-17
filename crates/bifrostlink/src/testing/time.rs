use std::time::Instant;

pub use tokio::time::{sleep, timeout};

pub fn now() -> Instant {
	Instant::now()
}
