use std::cell::RefCell;
use std::fmt;
use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use futures::future::BoxFuture;

use crate::cap::{AnchorSendToken, CapHandle};
use crate::peer::DynPeer;
use crate::pipe::Pipe;

pub(crate) type Cleanup = Box<dyn FnOnce() + Send + Sync>;
pub(crate) type Pump = BoxFuture<'static, ()>;

/// Unique per node
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ResourceId(pub u64);

// TODO: Move this to Rpc somehow?.. Should not be possible to overflow here, but still doesn't seem too good.
static NEXT_RESOURCE_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
	// Set during encode, drained into resource registry afterwards
	static SER_PARKED: RefCell<Option<Vec<(ResourceId, Cleanup)>>> = const { RefCell::new(None) };
	static SER_PEER: RefCell<Option<Arc<dyn DynPeer>>> = const { RefCell::new(None) };
	static SER_DEST_FALLBACK: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
	static SER_PUMPS: RefCell<Option<Vec<Pump>>> = const { RefCell::new(None) };
	static SER_LOCAL_CAPS: RefCell<Option<Vec<CapHandle>>> = const { RefCell::new(None) };
	static SER_SEND_TOKENS: RefCell<Option<Vec<AnchorSendToken>>> = const { RefCell::new(None) };
	// Set during decode
	static DE_PEER: RefCell<Option<Arc<dyn DynPeer>>> = const { RefCell::new(None) };
	static DE_LOCAL_CAPS: RefCell<Option<Vec<CapHandle>>> = const { RefCell::new(None) };
}

pub(crate) fn next_id() -> ResourceId {
	ResourceId(NEXT_RESOURCE_ID.fetch_add(1, Ordering::Relaxed))
}

pub(crate) fn encode_peer() -> Option<Arc<dyn DynPeer>> {
	SER_PEER.with(|p| p.borrow().clone())
}

pub(crate) fn decode_peer() -> Option<Arc<dyn DynPeer>> {
	DE_PEER.with(|p| p.borrow().clone())
}

pub(crate) fn push_local_cap(handle: CapHandle) -> Option<u32> {
	SER_LOCAL_CAPS.with(|c| {
		let mut c = c.borrow_mut();
		let caps = c.as_mut()?;
		let idx = caps.len() as u32;
		caps.push(handle);
		Some(idx)
	})
}

pub(crate) fn decode_local_caps() -> Option<Vec<CapHandle>> {
	DE_LOCAL_CAPS.with(|c| c.borrow().clone())
}

pub(crate) fn push_send_token(token: AnchorSendToken) {
	SER_SEND_TOKENS.with(|t| {
		if let Some(tokens) = t.borrow_mut().as_mut() {
			tokens.push(token);
		}
	});
}

pub(crate) fn destination<R>(f: impl FnOnce(Option<&[u8]>) -> R) -> R {
	SER_PEER.with(|p| {
		if let Some(peer) = p.borrow().as_ref() {
			return f(Some(peer.peer_bytes()));
		}
		SER_DEST_FALLBACK.with(|d| f(d.borrow().as_deref()))
	})
}

pub(crate) fn make_pipe_pair(hint: &str) -> Option<(Pipe, Pipe)> {
	SER_PEER.with(|p| p.borrow().as_ref().and_then(|peer| peer.pipe_pair(hint)))
}

pub(crate) fn push_pump(pump: Pump) -> bool {
	SER_PUMPS.with(|p| {
		let mut p = p.borrow_mut();
		let Some(pumps) = p.as_mut() else {
			return false;
		};
		pumps.push(pump);
		true
	})
}

pub(crate) fn pipe_host() -> Option<Arc<dyn DynPeer>> {
	decode_peer()
}

/// A handle to a resource owned elsewhere (or here, until serialized).
///
/// Dropping runs the cleanup, which might be remote. Serializing
/// encodes the resource id so the remote machine can ask the current one to clean it up.
pub struct Resource<T> {
	payload: T,
	on_drop: Mutex<Option<Cleanup>>,
	id: OnceLock<ResourceId>,
}

impl<T> Resource<T> {
	pub fn new(payload: T, cleanup: impl FnOnce() + Send + Sync + 'static) -> Self {
		Self {
			payload,
			on_drop: Mutex::new(Some(Box::new(cleanup))),
			id: OnceLock::new(),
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

	fn id(&self) -> ResourceId {
		*self.id.get_or_init(next_id)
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

	use super::{DE_PEER, Resource, ResourceId, SER_PARKED};
	use crate::pds::{Error, Input, Output, Result};

	pub fn serialize<T>(resource: &Resource<T>, output: &mut Output) -> Result<()> {
		let id = resource.id();
		SER_PARKED.with(|p| {
			let mut p = p.borrow_mut();
			let Some(parked) = p.as_mut() else {
				warn!("Resource can only be serialized inside a bifrostlink message");
				return Err(Error::InvalidValue);
			};
			let Some(cleanup) = resource.on_drop.lock().ok().and_then(|mut c| c.take()) else {
				warn!("Resource already serialized or dropped");
				return Err(Error::InvalidValue);
			};
			parked.push((id, cleanup));
			Ok(())
		})?;
		write_varint(output, id.0);
		Ok(())
	}

	pub fn id_size<T>(resource: &Resource<T>) -> usize {
		varint_size(resource.id().0)
	}

	pub fn read_id(input: &mut Input<'_>) -> Result<ResourceId> {
		Ok(ResourceId(read_varint(input)?))
	}

	pub fn adopt<T>(id: ResourceId, payload: T) -> Result<Resource<T>> {
		let on_drop = DE_PEER.with(|p| p.borrow().as_ref().map(|peer| peer.resource_drop(id)));
		let Some(on_drop) = on_drop else {
			warn!("Resource can only be deserialized inside a bifrostlink message");
			return Err(Error::InvalidValue);
		};
		Ok(Resource {
			payload,
			on_drop: std::sync::Mutex::new(Some(on_drop)),
			id: std::sync::OnceLock::new(),
		})
	}
}

pub(crate) struct RegisterResources<Address> {
	pub(crate) holder: Address,
	pub(crate) items: Vec<(ResourceId, Cleanup)>,
}

pub(crate) fn with_encode<R>(
	peer: Arc<dyn DynPeer>,
	f: impl FnOnce() -> R,
) -> (
	R,
	Vec<(ResourceId, Cleanup)>,
	Vec<Pump>,
	Vec<CapHandle>,
	Vec<AnchorSendToken>,
) {
	struct Guard;
	impl Drop for Guard {
		fn drop(&mut self) {
			SER_PARKED.with(|p| *p.borrow_mut() = None);
			SER_PEER.with(|p| *p.borrow_mut() = None);
			SER_PUMPS.with(|p| *p.borrow_mut() = None);
			SER_SEND_TOKENS.with(|t| *t.borrow_mut() = None);
		}
	}
	SER_PARKED.with(|p| {
		let prev = p.borrow_mut().replace(Vec::new());
		debug_assert!(prev.is_none(), "nested with_encode");
	});
	SER_PEER.with(|p| *p.borrow_mut() = Some(peer));
	SER_PUMPS.with(|p| *p.borrow_mut() = Some(Vec::new()));
	SER_SEND_TOKENS.with(|t| *t.borrow_mut() = Some(Vec::new()));
	let _g = Guard;
	let r = f();
	let parked = SER_PARKED.with(|p| p.borrow_mut().take().unwrap_or_default());
	let pumps = SER_PUMPS.with(|p| p.borrow_mut().take().unwrap_or_default());
	let tokens = SER_SEND_TOKENS.with(|t| t.borrow_mut().take().unwrap_or_default());
	(r, parked, pumps, Vec::new(), tokens)
}

pub(crate) fn with_encode_local<R>(
	f: impl FnOnce() -> R,
) -> (
	R,
	Vec<(ResourceId, Cleanup)>,
	Vec<Pump>,
	Vec<CapHandle>,
	Vec<AnchorSendToken>,
) {
	struct Guard;
	impl Drop for Guard {
		fn drop(&mut self) {
			SER_PARKED.with(|p| *p.borrow_mut() = None);
			SER_LOCAL_CAPS.with(|c| *c.borrow_mut() = None);
			SER_PUMPS.with(|p| *p.borrow_mut() = None);
		}
	}
	SER_PARKED.with(|p| *p.borrow_mut() = Some(Vec::new()));
	SER_LOCAL_CAPS.with(|c| *c.borrow_mut() = Some(Vec::new()));
	SER_PUMPS.with(|p| *p.borrow_mut() = Some(Vec::new()));
	let _g = Guard;
	let r = f();
	let parked = SER_PARKED.with(|p| p.borrow_mut().take().unwrap_or_default());
	let pumps = SER_PUMPS.with(|p| p.borrow_mut().take().unwrap_or_default());
	let local_caps = SER_LOCAL_CAPS.with(|c| c.borrow_mut().take().unwrap_or_default());
	(r, parked, pumps, local_caps, Vec::new())
}

#[cfg(test)]
pub(crate) fn with_encode_detached<R>(
	destination: Vec<u8>,
	f: impl FnOnce() -> R,
) -> (R, Vec<(ResourceId, Cleanup)>, Vec<Pump>) {
	struct Guard;
	impl Drop for Guard {
		fn drop(&mut self) {
			SER_PARKED.with(|p| *p.borrow_mut() = None);
			SER_DEST_FALLBACK.with(|d| *d.borrow_mut() = None);
			SER_PUMPS.with(|p| *p.borrow_mut() = None);
		}
	}
	SER_PARKED.with(|p| *p.borrow_mut() = Some(Vec::new()));
	SER_DEST_FALLBACK.with(|d| *d.borrow_mut() = Some(destination));
	SER_PUMPS.with(|p| *p.borrow_mut() = Some(Vec::new()));
	let _g = Guard;
	let r = f();
	let parked = SER_PARKED.with(|p| p.borrow_mut().take().unwrap_or_default());
	let pumps = SER_PUMPS.with(|p| p.borrow_mut().take().unwrap_or_default());
	(r, parked, pumps)
}

pub(crate) fn with_decode<R>(peer: Arc<dyn DynPeer>, f: impl FnOnce() -> R) -> R {
	struct Guard;
	impl Drop for Guard {
		fn drop(&mut self) {
			DE_PEER.with(|p| *p.borrow_mut() = None);
		}
	}
	DE_PEER.with(|p| *p.borrow_mut() = Some(peer));
	let _g = Guard;
	f()
}

pub(crate) fn with_decode_local<R>(local_caps: &[CapHandle], f: impl FnOnce() -> R) -> R {
	struct Guard;
	impl Drop for Guard {
		fn drop(&mut self) {
			DE_LOCAL_CAPS.with(|c| *c.borrow_mut() = None);
		}
	}
	DE_LOCAL_CAPS.with(|c| *c.borrow_mut() = Some(local_caps.to_vec()));
	let _g = Guard;
	f()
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
	fn serialize_outside_context_errors() {
		let res = Resource::new(1u64, || {});
		let mut output = crate::pds::Output::new();
		assert!(
			super::wire::serialize(&res, &mut output).is_err(),
			"serialize without encode context must fail"
		);
		assert!(
			super::wire::serialize(&res, &mut output).is_err(),
			"still fails, still armed"
		);
	}

	#[test]
	fn double_serialize_errors() {
		let res = Resource::new(1u64, || {});
		let mut output = crate::pds::Output::new();
		let (results, _parked, _pumps) = super::with_encode_detached(vec![], || {
			let first = super::wire::serialize(&res, &mut output);
			let second = super::wire::serialize(&res, &mut output);
			(first, second)
		});
		assert!(results.0.is_ok(), "first serialize ok");
		assert!(results.1.is_err(), "second serialize must error");
	}

	#[test]
	fn size_matches_serialized_id() {
		let res = Resource::new(1u64, || {});
		let size = super::wire::id_size(&res);
		let mut output = crate::pds::Output::new();
		let (result, _parked, _pumps) =
			super::with_encode_detached(vec![], || super::wire::serialize(&res, &mut output));
		result.expect("serialized");
		assert_eq!(output.into_inner().len(), size);
	}
}
