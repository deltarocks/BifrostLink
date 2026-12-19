use std::fmt;
use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;

pub(crate) type Cleanup = Box<dyn FnOnce() + Send + Sync>;
pub(crate) type Pump = BoxFuture<'static, ()>;

pub use crate::generated::ResourceId;

#[derive(Default)]
pub(crate) struct ResourceIds(AtomicU64);

impl ResourceIds {
	pub(crate) fn next(&self) -> ResourceId {
		ResourceId(self.0.fetch_add(1, Ordering::Relaxed) + 1)
	}
}

/// A handle to a resource owned elsewhere (or here, until serialized).
///
/// Dropping runs the cleanup, which might be remote. Serializing
/// encodes the resource id so the remote machine can ask the current one to clean it up.
pub struct Resource<T> {
	payload: T,
	on_drop: Mutex<Option<Cleanup>>,
	id: Mutex<Option<(Arc<ResourceIds>, ResourceId)>>,
}

impl<T> Resource<T> {
	pub fn new(payload: T, cleanup: impl FnOnce() + Send + Sync + 'static) -> Self {
		Self {
			payload,
			on_drop: Mutex::new(Some(Box::new(cleanup))),
			id: Mutex::new(None),
		}
	}

	pub fn get_and_leak(self) -> T {
		let mut me = ManuallyDrop::new(self);
		me.on_drop.get_mut().unwrap().take();
		// SAFETY: `me` is `ManuallyDrop`, so `payload` is never read again and
		// its destructor is not run by us.
		unsafe { std::ptr::read(&me.payload) }
	}

	pub fn get_and_drop(self) -> T {
		let mut me = ManuallyDrop::new(self);
		if let Some(f) = me.on_drop.get_mut().unwrap().take() {
			f();
		}
		// SAFETY: see `into_inner`.
		unsafe { std::ptr::read(&me.payload) }
	}

	fn id_in(&self, ids: &Arc<ResourceIds>) -> ResourceId {
		let mut bound = self.id.lock().unwrap_or_else(PoisonError::into_inner);
		match &*bound {
			Some((owner, id)) if Arc::ptr_eq(owner, ids) => *id,
			_ => {
				let id = ids.next();
				*bound = Some((ids.clone(), id));
				id
			}
		}
	}
}

impl<T> Deref for Resource<T> {
	type Target = T;
	fn deref(&self) -> &T {
		&self.payload
	}
}
impl<T> DerefMut for Resource<T> {
	fn deref_mut(&mut self) -> &mut T {
		&mut self.payload
	}
}

impl<T> Drop for Resource<T> {
	fn drop(&mut self) {
		if let Some(f) = self.on_drop.get_mut().ok().and_then(|s| s.take()) {
			f();
		}
	}
}

impl<T: fmt::Debug> fmt::Debug for Resource<T> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_tuple("Resource").field(&self.payload).finish()
	}
}

pub mod wire {
	use pds_bytes_runtime::protobuf::{read_varint, varint_size, write_varint};
	use tracing::warn;

	use super::{Resource, ResourceId};
	use crate::context::{DecodeBacking, EncodeSink};
	use crate::pds::{Backing, LinkError as Error, Input, Output, LinkResult as Result};

	pub fn serialize<T, S: EncodeSink>(
		resource: &Resource<T>,
		output: &mut Output<S>,
	) -> Result<()> {
		let context = output.sink_mut().encode_context();
		let id = resource.id_in(context.resource_ids());
		let Some(cleanup) = resource.on_drop.lock().ok().and_then(|mut c| c.take()) else {
			warn!("Resource already serialized or dropped");
			return Err(Error::from(crate::pds::InvalidResource {}));
		};
		context.park(id, cleanup);
		write_varint(output, id.0);
		Ok(())
	}

	pub fn id_size<T, S: EncodeSink>(resource: &Resource<T>, context: &mut S) -> usize {
		varint_size(resource.id_in(context.encode_context().resource_ids()).0)
	}

	pub fn read_id<'i, B: pds_bytes_runtime::Backing<'i>>(
		input: &mut Input<'i, B>,
	) -> Result<ResourceId> {
		Ok(ResourceId(read_varint(input)?))
	}

	pub fn adopt<T, B: Backing<'static> + DecodeBacking>(
		input: &mut Input<'static, B>,
		id: ResourceId,
		payload: T,
	) -> Result<Resource<T>> {
		let on_drop = input
			.backing()
			.decode_context()
			.decode_peer()
			.map(|peer| peer.resource_drop(id));
		let Some(on_drop) = on_drop else {
			warn!("Resource can only be deserialized inside a bifrostlink message");
			return Err(Error::from(crate::pds::InvalidResource {}));
		};
		Ok(Resource {
			payload,
			on_drop: std::sync::Mutex::new(Some(on_drop)),
			id: std::sync::Mutex::new(None),
		})
	}
}

pub(crate) struct RegisterResources<Address> {
	pub(crate) holder: Address,
	pub(crate) items: Vec<(ResourceId, Cleanup)>,
}

#[cfg(test)]
mod tests {
	use std::sync::{Arc, Mutex};

	use tokio::sync::oneshot;

	use super::Resource;
	use crate::testing::generated::test::{giver, taker};
	use crate::testing::{TestConfig, connect, linked};
	use crate::{Rpc, Rtt};

	type Give = Arc<dyn Fn(Resource<u64>) + Send + Sync>;

	struct OnGive(Give);
	impl giver::Server<TestConfig> for OnGive {
		async fn give(&self, _from: u32, res: Resource<u64>) {
			(self.0)(res)
		}
		async fn give_many(&self, _from: u32, _res: Vec<Resource<u64>>) {}
	}

	fn on_give(rpc: &Rpc<TestConfig>, f: impl Fn(Resource<u64>) + Send + Sync + 'static) {
		giver::Server::register_endpoints(OnGive(Arc::new(f)), rpc);
	}

	fn giver(rpc: &Rpc<TestConfig>, to: u32) -> giver::Client<TestConfig> {
		giver::Client::new(rpc.remote(to))
	}

	struct Taker {
		ask: Mutex<Option<oneshot::Sender<()>>>,
	}
	impl taker::Server<TestConfig> for Taker {
		async fn take(&self, _from: u32, res: Resource<u64>) -> Result<u64, taker::take::Error> {
			let v = *res;
			drop(res);
			Ok(v + 1)
		}
		async fn ask(&self, _from: u32) -> Result<Resource<u64>, taker::ask::Error> {
			let cleanup = self.ask.lock().unwrap().take().expect("called once");
			Ok(Resource::new(99u64, signal(cleanup)))
		}
	}

	fn signal(tx: oneshot::Sender<()>) -> impl FnOnce() + Send + Sync + 'static {
		let tx = Mutex::new(Some(tx));
		move || {
			if let Some(tx) = tx.lock().unwrap().take() {
				let _ = tx.send(());
			}
		}
	}

	#[tokio::test]
	async fn remote_drop_runs_cleanup() {
		let (a, b) = linked();

		// B's handler receives Give and lets it drop at the end of the future,
		// which sends ResourceDropped back to A.
		on_give(&b, drop);

		let (done_tx, done_rx) = oneshot::channel::<u64>();
		let done_tx = Mutex::new(Some(done_tx));
		let res = Resource::new(42u64, move || {
			let _ = done_tx.lock().unwrap().take().unwrap().send(42);
		});
		giver(&a, 2).give(res).expect("sent");

		assert_eq!(done_rx.await.unwrap(), 42, "cleanup should run on owner");
	}

	#[tokio::test]
	async fn unreachable_runs_cleanup() {
		let (a, b) = linked();

		// B keeps the handle alive (leaks it) so it never sends ResourceDropped.
		// It signals once it has received the resource.
		let (got_tx, got_rx) = oneshot::channel::<()>();
		let got_tx = Mutex::new(Some(got_tx));
		on_give(&b, move |g| {
			std::mem::forget(g); // never drop -> no remote ResourceDropped
			if let Some(t) = got_tx.lock().unwrap().take() {
				let _ = t.send(());
			}
		});

		let (done_tx, done_rx) = oneshot::channel::<()>();
		let done_tx = Mutex::new(Some(done_tx));
		let res = Resource::new(7u64, move || {
			let _ = done_tx.lock().unwrap().take().unwrap().send(());
		});
		giver(&a, 2).give(res).expect("sent");

		got_rx.await.unwrap();

		a.remove_direct(2);

		done_rx.await.unwrap();
	}

	#[tokio::test]
	async fn request_argument_runs_cleanup() {
		let (a, b) = linked();
		taker::Server::register_endpoints(
			Taker {
				ask: Mutex::new(None),
			},
			&b,
		);

		let (done_tx, done_rx) = oneshot::channel::<()>();
		let res = Resource::new(41u64, signal(done_tx));
		let resp = taker::Client::new(a.remote(2))
			.take(res)
			.await
			.expect("response");
		assert_eq!(resp, 42);

		done_rx.await.unwrap();
	}

	#[tokio::test]
	async fn response_carries_resource() {
		let (a, b) = linked();

		let (done_tx, done_rx) = oneshot::channel::<()>();
		taker::Server::register_endpoints(
			Taker {
				ask: Mutex::new(Some(done_tx)),
			},
			&b,
		);

		let res: Resource<u64> = taker::Client::new(a.remote(2))
			.ask()
			.await
			.expect("response");
		assert_eq!(*res, 99);
		drop(res); // -> ResourceDropped back to B
		done_rx.await.unwrap();
	}

	#[tokio::test]
	async fn proxy_chain_cleanup() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		let (pab, pba) = connect();
		let (pbc, pcb) = connect();
		a.add_direct(2, pab, Rtt(0)).expect("first connection");
		b.add_direct(1, pba, Rtt(0)).expect("first connection");
		b.add_direct(3, pbc, Rtt(0)).expect("first connection");
		c.add_direct(2, pcb, Rtt(0)).expect("first connection");

		// B forwards whatever it receives on to C.
		let to_c = giver(&b, 3);
		on_give(&b, move |res| to_c.give(res).expect("forwarded"));
		// C drops it => unwinds B => A.
		on_give(&c, drop);

		let (done_tx, done_rx) = oneshot::channel::<()>();
		let res = Resource::new(5u64, signal(done_tx));
		giver(&a, 2).give(res).expect("sent");

		done_rx.await.unwrap();
	}

	#[tokio::test]
	async fn cleanup_runs_once() {
		use std::sync::atomic::{AtomicUsize, Ordering};

		let (a, b) = linked();
		on_give(&b, drop);

		let count = Arc::new(AtomicUsize::new(0));
		let (done_tx, done_rx) = oneshot::channel::<()>();
		let done_tx = Mutex::new(Some(done_tx));
		let c2 = count.clone();
		let res = Resource::new(1u64, move || {
			c2.fetch_add(1, Ordering::SeqCst);
			let _ = done_tx.lock().unwrap().take().unwrap().send(());
		});
		giver(&a, 2).give(res).expect("sent");

		done_rx.await.unwrap();
		assert_eq!(count.load(Ordering::SeqCst), 1);
	}

	#[tokio::test]
	async fn multiple_resources_in_one_message() {
		let (a, b) = linked();
		on_give(&b, drop);

		let (t1, r1) = oneshot::channel::<()>();
		let (t2, r2) = oneshot::channel::<()>();
		let (t3, r3) = oneshot::channel::<()>();
		let res = vec![
			Resource::new(1u64, signal(t1)),
			Resource::new(2u64, signal(t2)),
			Resource::new(3u64, signal(t3)),
		];
		giver(&a, 2).give_many(res).expect("sent");

		r1.await.unwrap();
		r2.await.unwrap();
		r3.await.unwrap();
	}

	#[test]
	fn local_drop_runs_cleanup() {
		use std::sync::atomic::{AtomicBool, Ordering};
		let flag = Arc::new(AtomicBool::new(false));
		let f = flag.clone();
		{
			let _r = Resource::new((), move || f.store(true, Ordering::SeqCst));
		}
		assert!(flag.load(Ordering::SeqCst));
	}

	#[test]
	fn into_inner_disarms() {
		use std::sync::atomic::{AtomicBool, Ordering};
		let flag = Arc::new(AtomicBool::new(false));
		let f = flag.clone();
		let res = Resource::new(123u64, move || f.store(true, Ordering::SeqCst));
		assert_eq!(res.get_and_leak(), 123);
		assert!(!flag.load(Ordering::SeqCst), "cleanup must not run");
	}

	#[test]
	fn close_runs_and_returns() {
		use std::sync::atomic::{AtomicBool, Ordering};
		let flag = Arc::new(AtomicBool::new(false));
		let f = flag.clone();
		let res = Resource::new(123u64, move || f.store(true, Ordering::SeqCst));
		assert_eq!(res.get_and_drop(), 123);
		assert!(flag.load(Ordering::SeqCst));
	}

	#[test]
	fn double_serialize_errors() {
		let res = Resource::new(1u64, || {});
		let mut output =
			crate::pds::Output::with_sink(crate::context::EncodeContext::detached(vec![]));
		let first = super::wire::serialize(&res, &mut output);
		let second = super::wire::serialize(&res, &mut output);
		assert!(first.is_ok(), "first serialize ok");
		assert!(second.is_err(), "second serialize must error");
	}

	#[test]
	fn size_matches_serialized_id() {
		let res = Resource::new(1u64, || {});
		let mut output =
			crate::pds::Output::with_sink(crate::context::EncodeContext::detached(vec![]));
		let size = super::wire::id_size(&res, output.sink_mut());
		super::wire::serialize(&res, &mut output).expect("serialized");
		assert_eq!(output.into_inner().len(), size);
	}
}
