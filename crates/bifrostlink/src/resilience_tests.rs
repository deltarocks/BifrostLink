//! End-to-end tests for Phases 1-4:
//! - Phase 1: First-class `Stream<T>` capability (pipelining, async setup errors, checkpoints).
//! - Phase 2: Capability-scoped lifecycles (requests, child streams, scoped/detached pipes, typed revoke, proxy revoke).
//! - Phase 3: Overflow policies (`lag`, `conflate`, `compact`, `coalesce`), `WatchStream`, `CollectionStream`.
//! - Phase 4: Uniform `resume` (Tier 1 grace, Tier 2 `on_resume`, singleflight `CapSync`, zombie cleanup, offline revoke, fail-fast unary, resumable streams).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(madsim)]
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::Notify;

use crate::testing::TestConfig;
use crate::testing::generated::test::{
	Counter, CounterPair, IoFailed, NoGrant, Session, factory, session,
};
#[cfg(madsim)]
use crate::testing::time::sleep;
#[cfg(madsim)]
use crate::testing::{link, linked};
#[cfg(madsim)]
use crate::CollectionUpdate;
use crate::{
	CapControl, CollectionFrame, CollectionSink, KeyedStreamSink, Overflow, Pipe,
	PushResult, RpcError, Stream, StreamSink, WeakRpc,
};
#[cfg(madsim)]
use crate::Rpc;

// ---------------------------------------------------------------------------
// Shared test Session server
// ---------------------------------------------------------------------------

struct SessionState {
	name: String,
	rpc: WeakRpc<TestConfig>,
	peer: u32,
	ctrl: Mutex<Option<CapControl<session::Error>>>,
	released: AtomicU64,
	slow_aborted: AtomicU64,
	config_sink: Mutex<Option<StreamSink<String, session::Error>>>,
	config_value: Mutex<String>,
	items_sink: Mutex<Option<CollectionSink<String, u64, session::Error>>>,
	items_state: Mutex<Vec<(String, u64)>>,
	events_log: Mutex<Vec<(u64, String)>>,
	events_sink: Mutex<Option<StreamSink<(u64, String), session::Error>>>,
	output_chunks: Mutex<Vec<(u64, Vec<u8>)>>,
	output_sink: Mutex<Option<StreamSink<(u64, Vec<u8>), session::Error>>>,
	log_lines: Mutex<Vec<(u64, String)>>,
	log_sink: Mutex<Option<StreamSink<(u64, String), session::Error>>>,
	compacted_sink: Mutex<Option<KeyedStreamSink<String, String, session::Error>>>,
	slow_started: Notify,
	slow_release: Notify,
	fail_next_events_with_nogrant: AtomicBool,
}

#[cfg_attr(not(madsim), allow(dead_code))]
impl SessionState {
	fn new(name: impl Into<String>, rpc: WeakRpc<TestConfig>, peer: u32) -> Arc<Self> {
		Arc::new(Self {
			name: name.into(),
			rpc,
			peer,
			ctrl: Mutex::new(None),
			released: AtomicU64::new(0),
			slow_aborted: AtomicU64::new(0),
			config_sink: Mutex::new(None),
			config_value: Mutex::new("v1".to_owned()),
			items_sink: Mutex::new(None),
			items_state: Mutex::new(vec![("a".to_owned(), 1), ("b".to_owned(), 2)]),
			events_log: Mutex::new(vec![(1, "e1".to_owned()), (2, "e2".to_owned())]),
			events_sink: Mutex::new(None),
			output_chunks: Mutex::new(vec![(5, b"hello".to_vec())]),
			output_sink: Mutex::new(None),
			log_lines: Mutex::new(vec![(1, "l1".to_owned()), (2, "l2".to_owned())]),
			log_sink: Mutex::new(None),
			compacted_sink: Mutex::new(None),
			slow_started: Notify::new(),
			slow_release: Notify::new(),
			fail_next_events_with_nogrant: AtomicBool::new(false),
		})
	}

	fn push_event(&self, seq: u64, msg: impl Into<String>) -> PushResult {
		let msg = msg.into();
		self.events_log.lock().expect("lock").push((seq, msg.clone()));
		if let Some(sink) = self.events_sink.lock().expect("lock").as_ref() {
			sink.push((seq, msg))
		} else {
			PushResult::Closed
		}
	}

	fn push_output(&self, offset: u64, bytes: &[u8]) -> PushResult {
		self.output_chunks
			.lock()
			.expect("lock")
			.push((offset, bytes.to_vec()));
		if let Some(sink) = self.output_sink.lock().expect("lock").as_ref() {
			sink.push((offset, bytes.to_vec()))
		} else {
			PushResult::Closed
		}
	}

	fn push_log(&self, seq: u64, line: impl Into<String>) {
		let line = line.into();
		self.log_lines.lock().expect("lock").push((seq, line.clone()));
		if let Some(sink) = self.log_sink.lock().expect("lock").clone() {
			tokio::spawn(async move {
				let _ = sink.send((seq, line)).await;
			});
		}
	}

	fn set_config(&self, val: impl Into<String>) {
		let val = val.into();
		*self.config_value.lock().expect("lock") = val.clone();
		if let Some(sink) = self.config_sink.lock().expect("lock").as_ref() {
			let _ = sink.push(val);
		}
	}

	fn upsert_item(&self, key: impl Into<String>, val: u64) {
		let key = key.into();
		{
			let mut items = self.items_state.lock().expect("lock");
			if let Some(entry) = items.iter_mut().find(|(k, _)| *k == key) {
				entry.1 = val;
			} else {
				items.push((key.clone(), val));
			}
		}
		if let Some(sink) = self.items_sink.lock().expect("lock").as_ref() {
			let _ = sink.upsert(key, val);
		}
	}

	fn revoke(&self, err: session::Error) {
		if let Some(ctrl) = self.ctrl.lock().expect("lock").clone() {
			ctrl.revoke(err);
		}
	}
}

struct TestSession {
	state: Arc<SessionState>,
}

struct AbortCounter(Arc<SessionState>, bool);

impl Drop for AbortCounter {
	fn drop(&mut self) {
		if !self.1 {
			self.0.slow_aborted.fetch_add(1, Ordering::SeqCst);
		}
	}
}

impl session::Server for TestSession {
	fn resume_id(&self) -> Option<Vec<u8>> {
		Some(format!("sess:{}", self.state.name).into_bytes())
	}

	fn on_release(&self) {
		self.state.released.fetch_add(1, Ordering::SeqCst);
	}

	async fn ping(&self, n: u64) -> Result<u64, session::Error> {
		Ok(n + 1)
	}

	async fn config(&self) -> Result<Stream<String, session::Error>, session::Error> {
		let (stream, sink) = Stream::channel();
		let initial = self.state.config_value.lock().expect("lock").clone();
		let _ = sink.push(initial);
		*self.state.config_sink.lock().expect("lock") = Some(sink);
		Ok(stream)
	}

	async fn items(
		&self,
	) -> Result<Stream<CollectionFrame<String, u64>, session::Error>, session::Error> {
		let (stream, sink) = CollectionSink::channel();
		let initial = self.state.items_state.lock().expect("lock").clone();
		*self.state.items_sink.lock().expect("lock") = Some(sink.clone());
		tokio::spawn(async move {
			let _ = sink.send_snapshot(initial).await;
		});
		Ok(stream)
	}

	async fn events(
		&self,
		from: Option<u64>,
	) -> Result<Stream<(u64, String), session::Error>, session::Error> {
		if self
			.state
			.fail_next_events_with_nogrant
			.swap(false, Ordering::SeqCst)
		{
			return Err(NoGrant {
				grant: "events".into(),
			}
			.into());
		}
		if from == Some(9999) {
			return Err(RpcError::Expired.into());
		}
		let (stream, sink) = Stream::channel_with_overflow(Overflow::Lag(4));
		let backlog: Vec<(u64, String)> = self
			.state
			.events_log
			.lock()
			.expect("lock")
			.iter()
			.filter(|(seq, _)| from.is_none_or(|c| *seq > c))
			.cloned()
			.collect();
		sink.ready();
		for item in backlog {
			let _ = sink.push(item);
		}
		*self.state.events_sink.lock().expect("lock") = Some(sink);
		Ok(stream)
	}

	async fn output(
		&self,
		from: Option<u64>,
	) -> Result<Stream<(u64, Vec<u8>), session::Error>, session::Error> {
		let (stream, sink) = Stream::channel();
		let backlog: Vec<(u64, Vec<u8>)> = self
			.state
			.output_chunks
			.lock()
			.expect("lock")
			.iter()
			.filter(|(off, _)| from.is_none_or(|c| *off > c))
			.cloned()
			.collect();
		let sink_bg = sink.clone();
		*self.state.output_sink.lock().expect("lock") = Some(sink);
		tokio::spawn(async move {
			for chunk in backlog {
				if sink_bg.send(chunk).await.is_err() {
					return;
				}
			}
		});
		Ok(stream)
	}

	async fn log(
		&self,
		from: Option<u64>,
	) -> Result<Stream<(u64, String), session::Error>, session::Error> {
		let (stream, sink) = Stream::channel();
		let backlog: Vec<(u64, String)> = self
			.state
			.log_lines
			.lock()
			.expect("lock")
			.iter()
			.filter(|(seq, _)| from.is_none_or(|c| *seq > c))
			.cloned()
			.collect();
		sink.ready();
		let sink_bg = sink.clone();
		*self.state.log_sink.lock().expect("lock") = Some(sink);
		tokio::spawn(async move {
			for line in backlog {
				if sink_bg.send(line).await.is_err() {
					return;
				}
			}
		});
		Ok(stream)
	}

	async fn attach_pipe(&self, detached: bool) -> Result<Pipe, session::Error> {
		let rpc = self
			.state
			.rpc
			.clone()
			.upgrade()
			.ok_or_else(|| IoFailed {
				message: "rpc closed".into(),
			})?;
		let (mut pipe, accept) = rpc
			.remote(self.state.peer)
			.pipe("session-pipe")
			.await
			.map_err(|e| IoFailed {
				message: e.to_string(),
			})?;
		if detached {
			pipe.detach();
		}
		tokio::spawn(async move {
			let Ok(mut stream) = accept.accept().await else {
				return;
			};
			let mut buf = [0u8; 256];
			while let Ok(n) = stream.read(&mut buf).await {
				if n == 0 {
					break;
				}
				if stream.write_all(&buf[..n]).await.is_err() {
					break;
				}
			}
		});
		Ok(pipe)
	}

	async fn slow_op(&self, id: u64) -> Result<u64, session::Error> {
		let mut guard = AbortCounter(self.state.clone(), false);
		self.state.slow_started.notify_one();
		self.state.slow_release.notified().await;
		guard.1 = true;
		Ok(id)
	}

	async fn compacted(&self) -> Result<Stream<String, session::Error>, session::Error> {
		let (stream, sink) = Stream::keyed_channel::<String>(4);
		*self.state.compacted_sink.lock().expect("lock") = Some(sink);
		Ok(stream)
	}
}

struct SessionFactory {
	rpc: WeakRpc<TestConfig>,
	sessions: Arc<Mutex<HashMap<String, Arc<SessionState>>>>,
}

impl factory::Server<TestConfig> for SessionFactory {
	async fn create(&self, _from: u32, _initial: u64, _fail: bool) -> Result<Counter, factory::Error> {
		Err(IoFailed { message: "unused".into() }.into())
	}
	async fn create_pair(
		&self,
		_from: u32,
		_label: String,
		_a: u64,
		_b: u64,
	) -> Result<CounterPair, factory::Error> {
		Err(IoFailed { message: "unused".into() }.into())
	}
	async fn sum_two(&self, _from: u32, _a: Counter, _b: Counter) -> Result<u64, factory::Error> {
		Ok(0)
	}
	async fn check_local(&self, _from: u32, _c: Counter) -> Result<bool, factory::Error> {
		Ok(false)
	}
	async fn use_callback(&self, _from: u32, _cb: Counter, _by: u64) -> Result<u64, factory::Error> {
		Ok(0)
	}
	async fn stream_counters(
		&self,
		_from: u32,
		_count: u64,
	) -> Result<Stream<Counter, factory::Error>, factory::Error> {
		Ok(Stream::empty())
	}
	async fn create_session(&self, from: u32, name: String) -> Result<Session, factory::Error> {
		let st = SessionState::new(name.clone(), self.rpc.clone(), from);
		let (cap, ctrl) = Session::controlled(TestSession { state: st.clone() });
		*st.ctrl.lock().expect("lock") = Some(ctrl);
		self.sessions.lock().expect("lock").insert(name, st);
		Ok(cap)
	}
}

// ---------------------------------------------------------------------------
// Phase 3 unit tests (overflow policies, pull-after-credit, checkpoints, watch, collection)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stream_overflow_lag_conflate_compact_coalesce_and_checkpoints() {
	// 1. Lag(4): 4 buffered items succeed, 5th overflows -> RpcError::Lagged
	{
		let (mut stream, sink) = Stream::<u64, RpcError>::channel_with_overflow(Overflow::Lag(4));
		assert_eq!(sink.push(1), PushResult::Ok);
		assert_eq!(sink.push(2), PushResult::Ok);
		assert_eq!(sink.push(3), PushResult::Ok);
		assert_eq!(sink.push(4), PushResult::Ok);
		assert_eq!(sink.push(5), PushResult::Closed);
		let err = stream.next().await.expect("lag error").unwrap_err();
		assert!(matches!(err, RpcError::Lagged));
	}

	// 2. Conflate: latest wins, zero stale values
	{
		let (mut stream, sink) = Stream::<u64, RpcError>::channel_with_overflow(Overflow::Conflate);
		assert_eq!(sink.push(10), PushResult::Ok);
		assert_eq!(sink.push(20), PushResult::Ok);
		assert_eq!(sink.push(30), PushResult::Ok);
		sink.end();
		assert_eq!(stream.next().await.unwrap().unwrap(), 30);
		assert!(stream.next().await.is_none());
	}

	// 3. Compact(3): updating existing keys in place never lags; >3 distinct keys lags
	{
		let (mut stream, sink) = Stream::<String, RpcError>::keyed_channel::<String>(3);
		assert_eq!(sink.push_keyed("k1".into(), "a1".into()), PushResult::Ok);
		assert_eq!(sink.push_keyed("k2".into(), "b1".into()), PushResult::Ok);
		assert_eq!(sink.push_keyed("k1".into(), "a2".into()), PushResult::Ok);
		assert_eq!(sink.push_keyed("k3".into(), "c1".into()), PushResult::Ok);
		assert_eq!(sink.push_keyed("k2".into(), "b2".into()), PushResult::Ok);
		sink.end();
		let mut got = Vec::new();
		while let Some(v) = stream.next().await {
			got.push(v.unwrap());
		}
		assert_eq!(got, vec!["a2", "b2", "c1"]);

		// Exceeding max distinct keys (3) triggers Lagged
		let (mut s2, sink2) = Stream::<String, RpcError>::keyed_channel::<String>(2);
		assert_eq!(sink2.push_keyed("k1".into(), "1".into()), PushResult::Ok);
		assert_eq!(sink2.push_keyed("k2".into(), "2".into()), PushResult::Ok);
		assert_eq!(sink2.push_keyed("k3".into(), "3".into()), PushResult::Closed);
		assert!(matches!(s2.next().await.unwrap().unwrap_err(), RpcError::Lagged));
	}

	// 4. Coalesce(10): merges byte chunks preserving latest cursor; >10 bytes lags
	{
		let (stream, sink) = Stream::<(u64, Vec<u8>), RpcError>::channel();
		let mut stream = stream.__with_coalesce(10);
		assert_eq!(sink.push((3, b"abc".to_vec())), PushResult::Ok);
		assert_eq!(sink.push((7, b"defg".to_vec())), PushResult::Ok);
		let (cur, bytes) = stream.next().await.unwrap().unwrap();
		assert_eq!(cur, 7);
		assert_eq!(bytes, b"abcdefg");

		// Exceeding 10 bytes triggers Lagged
		assert_eq!(sink.push((15, vec![1u8; 8])), PushResult::Ok);
		assert_eq!(sink.push((20, vec![2u8; 5])), PushResult::Closed);
		assert!(matches!(
			stream.next().await.unwrap().unwrap_err(),
			RpcError::Lagged
		));
	}

	// 5. Ready / bookmark checkpoint resolves stream.ready() on empty stream without fake item
	{
		let (mut stream, sink) = Stream::<String, RpcError>::channel();
		sink.ready();
		stream.ready().await.unwrap();
		sink.end();
		assert!(stream.next().await.is_none());
	}
}

#[tokio::test]
async fn collection_stream_chunked_reset_and_backends() {
	// 300 entries > COLLECTION_RESET_CHUNK_SIZE (256) exercises ResetStart / ResetChunk / ResetCommit
	let (raw_stream, sink) = CollectionSink::<String, u64, RpcError>::channel();
	let entries: Vec<(String, u64)> = (0..300u64).map(|i| (format!("k{i:03}"), i)).collect();
	tokio::spawn(async move {
		sink.send_snapshot(entries).await.unwrap();
		assert_eq!(sink.upsert("k000".into(), 999), PushResult::Ok);
		assert_eq!(sink.remove("k001".into()), PushResult::Ok);
		assert_eq!(sink.upsert("k999".into(), 42), PushResult::Ok);
		sink.end();
	});

	let mut coll = crate::CollectionStream::__from_stream(raw_stream);
	let mut map = BTreeMap::<String, u64>::new();
	coll.drive(&mut map).await.unwrap();

	assert_eq!(map.len(), 300); // 300 - 1 removed + 1 inserted
	assert_eq!(map.get("k000"), Some(&999));
	assert_eq!(map.get("k001"), None);
	assert_eq!(map.get("k299"), Some(&299));
	assert_eq!(map.get("k999"), Some(&42));
}

// ---------------------------------------------------------------------------
// Phase 2 & Phase 4 madsim tests
// ---------------------------------------------------------------------------

#[cfg(madsim)]
#[tokio::test]
async fn cap_scoped_teardown_requests_streams_and_pipes_on_release() {
	let (a, b) = linked();
	let sessions = Arc::new(Mutex::new(HashMap::new()));
	factory::Server::register_endpoints(
		SessionFactory {
			rpc: b.clone().downgrade(),
			sessions: sessions.clone(),
		},
		&b,
	);
	let fac = factory::Client::new(a.remote(2));
	let sess = fac.create_session("scope-release".into()).await.unwrap();
	let st = sessions
		.lock()
		.expect("lock")
		.get("scope-release")
		.unwrap()
		.clone();

	// Open a non-resumable scoped child stream, a scoped pipe, a detached pipe, and an in-flight slow_op
	let mut compacted = sess.compacted();
	// Trigger setup & wait for compacted sink to be installed on server
	let compacted_task = tokio::spawn(async move { compacted.next().await });
	for _ in 0..100 {
		if st.compacted_sink.lock().expect("lock").is_some() {
			break;
		}
		sleep(Duration::from_millis(2)).await;
	}
	assert!(st.compacted_sink.lock().expect("lock").is_some());

	let scoped_pipe = sess.attach_pipe(false).await.unwrap();
	let mut scoped_io = scoped_pipe.connect().await.unwrap();
	scoped_io.write_all(b"ping").await.unwrap();
	let mut buf = [0u8; 4];
	scoped_io.read_exact(&mut buf).await.unwrap();
	assert_eq!(&buf, b"ping");

	let detached_pipe = sess.attach_pipe(true).await.unwrap();
	let mut detached_io = detached_pipe.connect().await.unwrap();
	detached_io.write_all(b"keep").await.unwrap();
	detached_io.read_exact(&mut buf).await.unwrap();
	assert_eq!(&buf, b"keep");

	// Start slow_op WITHOUT cloning `sess` so `drop(sess)` releases the last client ref!
	let slow_fut = sess.slow_op(7);
	let slow_handle = tokio::spawn(slow_fut);
	st.slow_started.notified().await;

	// Drop the Session capability -> triggers CapRelease teardown on server!
	drop(sess);
	// Child compacted stream's server sink must be closed on parent release!
	for _ in 0..100 {
		if st.compacted_sink.lock().expect("lock").as_ref().is_some_and(|s| s.is_closed()) {
			break;
		}
		sleep(Duration::from_millis(5)).await;
	}
	assert!(st.compacted_sink.lock().expect("lock").as_ref().unwrap().is_closed());
	drop(compacted_task);

	// Wait for server on_release and slow_op abort
	for _ in 0..200 {
		if st.released.load(Ordering::SeqCst) >= 1 && st.slow_aborted.load(Ordering::SeqCst) >= 1 {
			break;
		}
		sleep(Duration::from_millis(5)).await;
	}
	assert_eq!(st.released.load(Ordering::SeqCst), 1);
	assert_eq!(st.slow_aborted.load(Ordering::SeqCst), 1);
	drop(slow_handle);

	// Scoped pipe MUST be reset!
	let mut tmp = [0u8; 4];
	let res = scoped_io.read(&mut tmp).await;
	assert!(
		res.is_err() || matches!(res, Ok(0)),
		"expected scoped pipe to close on cap release, got {res:?}"
	);

	// Detached pipe MUST still echo!
	detached_io.write_all(b"live").await.unwrap();
	detached_io.read_exact(&mut buf).await.unwrap();
	assert_eq!(&buf, b"live");
}

#[cfg(madsim)]
#[tokio::test]
async fn cap_typed_revoke_and_multihop_proxy_forwarding() {
	// 3-node chain: A <-> B <-> C; C hosts Session, B forwards to A via proxy!
	let a = Rpc::<TestConfig>::new(1);
	let b = Rpc::<TestConfig>::new(2);
	let c = Rpc::<TestConfig>::new(3);
	link(&a, &b);
	link(&b, &c);

	let sessions = Arc::new(Mutex::new(HashMap::new()));
	factory::Server::register_endpoints(
		SessionFactory {
			rpc: c.clone().downgrade(),
			sessions: sessions.clone(),
		},
		&c,
	);

	// Forwarder factory on B that fetches a Session from C and hands it to A (ProxyCapServer!)
	struct ProxyFactory(factory::Client<TestConfig>);
	impl factory::Server<TestConfig> for ProxyFactory {
		async fn create(&self, _: u32, _: u64, _: bool) -> Result<Counter, factory::Error> {
			Err(IoFailed { message: "unused".into() }.into())
		}
		async fn create_pair(
			&self,
			_: u32,
			_: String,
			_: u64,
			_: u64,
		) -> Result<CounterPair, factory::Error> {
			Err(IoFailed { message: "unused".into() }.into())
		}
		async fn sum_two(&self, _: u32, _: Counter, _: Counter) -> Result<u64, factory::Error> {
			Ok(0)
		}
		async fn check_local(&self, _: u32, _: Counter) -> Result<bool, factory::Error> {
			Ok(false)
		}
		async fn use_callback(&self, _: u32, _: Counter, _: u64) -> Result<u64, factory::Error> {
			Ok(0)
		}
		async fn stream_counters(
			&self,
			_: u32,
			_: u64,
		) -> Result<Stream<Counter, factory::Error>, factory::Error> {
			Ok(Stream::empty())
		}
		async fn create_session(&self, _: u32, name: String) -> Result<Session, factory::Error> {
			self.0.create_session(name).await
		}
	}
	factory::Server::register_endpoints(ProxyFactory(factory::Client::new(b.remote(3))), &b);

	// Part 1: 3-hop ProxyCapServer (A -> B -> C) forwards typed NoGrant revocation!
	let proxy_fac = factory::Client::new(a.remote(2));
	let proxied = proxy_fac.create_session("revoked-proxy".into()).await.unwrap();
	let st_proxy = sessions
		.lock()
		.expect("lock")
		.get("revoked-proxy")
		.unwrap()
		.clone();
	assert_eq!(proxied.ping(10).await.unwrap(), 11);
	let slow_proxy = tokio::spawn(proxied.slow_op(42));
	st_proxy.slow_started.notified().await;
	st_proxy.revoke(session::Error::NoGrant(NoGrant {
		grant: "agents".into(),
	}));
	let slow_err = slow_proxy.await.unwrap().unwrap_err();
	assert!(
		matches!(slow_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "agents"),
		"expected NoGrant on proxied slow_op, got {slow_err:?}"
	);
	let ping_err = proxied.ping(1).await.unwrap_err();
	assert!(
		matches!(ping_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "agents"),
		"expected NoGrant on future proxied ping, got {ping_err:?}"
	);

	// Part 2: Direct cap typed NoGrant revocation kills active child stream, slow_op, and scoped pipe!
	let direct_fac_rev = factory::Client::new(a.remote(3));
	let sess = direct_fac_rev.create_session("revoked-direct".into()).await.unwrap();
	let st = sessions
		.lock()
		.expect("lock")
		.get("revoked-direct")
		.unwrap()
		.clone();
	let mut events = sess.events();
	assert_eq!(events.next().await.unwrap().unwrap(), "e1");
	assert_eq!(events.next().await.unwrap().unwrap(), "e2");
	let slow = tokio::spawn(sess.slow_op(43));
	st.slow_started.notified().await;
	st.revoke(session::Error::NoGrant(NoGrant {
		grant: "agents".into(),
	}));
	let slow_err = slow.await.unwrap().unwrap_err();
	assert!(
		matches!(slow_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "agents"),
		"expected NoGrant on direct slow_op, got {slow_err:?}"
	);
	let ev_err = events.next().await.expect("error").unwrap_err();
	assert!(
		matches!(ev_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "agents"),
		"expected NoGrant on events stream, got {ev_err:?}"
	);
	let ping_err = sess.ping(1).await.unwrap_err();
	assert!(
		matches!(ping_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "agents"),
		"expected NoGrant on future direct ping, got {ping_err:?}"
	);

	// Async setup error propagation (0-RTT pipelined stream setup throws NoGrant)
	let direct_fac = factory::Client::new(a.remote(3));
	let sess2 = direct_fac.create_session("setup-err".into()).await.unwrap();
	let st2 = sessions
		.lock()
		.expect("lock")
		.get("setup-err")
		.unwrap()
		.clone();
	st2.fail_next_events_with_nogrant
		.store(true, Ordering::SeqCst);
	let mut failing_events = sess2.events();
	let setup_err = failing_events.next().await.expect("error").unwrap_err();
	assert!(
		matches!(setup_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "events"),
		"expected NoGrant from async stream setup, got {setup_err:?}"
	);
}

#[cfg(madsim)]
#[tokio::test]
async fn resumable_cap_grace_hit_singleflight_and_streams_continue() {
	let (a, b) = linked();
	b.set_cap_grace(Duration::from_secs(30));

	let sessions = Arc::new(Mutex::new(HashMap::new()));
	factory::Server::register_endpoints(
		SessionFactory {
			rpc: b.clone().downgrade(),
			sessions: sessions.clone(),
		},
		&b,
	);
	let fac = factory::Client::new(a.remote(2));
	let sess = fac.create_session("grace-hit".into()).await.unwrap();
	assert_eq!(sess.resume_id().as_deref(), Some(b"sess:grace-hit".as_slice()));
	let st = sessions
		.lock()
		.expect("lock")
		.get("grace-hit")
		.unwrap()
		.clone();

	// Start all 5 resumable streams + a scoped pipe!
	let resyncs = Arc::new(AtomicU64::new(0));
	let mut watch = sess.config().on_resync({
		let r = resyncs.clone();
		move || {
			r.fetch_add(1, Ordering::SeqCst);
		}
	});
	let mut coll = sess.items();
	let mut events = sess.events().on_resync({
		let r = resyncs.clone();
		move || {
			r.fetch_add(1, Ordering::SeqCst);
		}
	});
	let mut log = sess.log();
	let mut output = sess.output();

	// Read initial state from all streams
	assert_eq!(watch.next().await.unwrap().unwrap(), "v1");
	assert_eq!(watch.current().map(String::as_str), Some("v1"));

	let snap = coll.next().await.unwrap().unwrap();
	assert!(matches!(snap, CollectionUpdate::Reset(ref entries) if entries.len() == 2));

	assert_eq!(events.next().await.unwrap().unwrap(), "e1");
	assert_eq!(events.next().await.unwrap().unwrap(), "e2");
	assert_eq!(events.last_cursor(), Some(&2));

	assert_eq!(log.next().await.unwrap().unwrap(), "l1");
	assert_eq!(log.next().await.unwrap().unwrap(), "l2");

	assert_eq!(output.next().await.unwrap().unwrap(), b"hello".to_vec());
	assert_eq!(output.last_cursor(), Some(&5));

	// Scoped pipe open across transient disconnect
	let scoped_pipe = sess.attach_pipe(false).await.unwrap();
	let mut pipe_io = scoped_pipe.connect().await.unwrap();
	pipe_io.write_all(b"pre!").await.unwrap();
	let mut buf = [0u8; 4];
	pipe_io.read_exact(&mut buf).await.unwrap();
	assert_eq!(&buf, b"pre!");

	// Disconnect link!
	a.remove_direct(2);
	b.remove_direct(1);
	sleep(Duration::from_millis(30)).await;

	// Unary call while detached MUST fail fast with Disconnected!
	let ping_err = sess.ping(1).await.unwrap_err();
	assert!(
		matches!(ping_err, session::Error::Rpc(RpcError::Disconnected)),
		"expected Disconnected while detached, got {ping_err:?}"
	);
	// Server MUST NOT have released the resumable Session during grace!
	assert_eq!(st.released.load(Ordering::SeqCst), 0);

	// Mutate server state while offline
	st.set_config("v2-after-reconnect");
	st.upsert_item("c", 30);
	let _ = st.push_event(3, "e3-offline");
	st.push_log(3, "l3-offline");
	let _ = st.push_output(11, b" world");

	// Reconnect within grace!
	link(&a, &b);

	// All 5 streams MUST resume automatically via singleflight CapSync with 0 dropped/duplicated items!
	assert_eq!(watch.next().await.unwrap().unwrap(), "v2-after-reconnect");
	let snap2 = coll.next().await.unwrap().unwrap();
	assert!(
		matches!(snap2, CollectionUpdate::Reset(ref entries) if entries.iter().any(|(k, v)| k == "c" && *v == 30))
	);
	assert_eq!(events.next().await.unwrap().unwrap(), "e3-offline");
	assert_eq!(events.last_cursor(), Some(&3));
	assert_eq!(log.next().await.unwrap().unwrap(), "l3-offline");
	assert_eq!(output.next().await.unwrap().unwrap(), b" world".to_vec());
	assert_eq!(output.last_cursor(), Some(&11));

	// on_resync MUST have fired!
	assert!(resyncs.load(Ordering::SeqCst) >= 2);

	// Unary calls work again on the rebound CapId!
	assert_eq!(sess.ping(99).await.unwrap(), 100);
	assert_eq!(st.released.load(Ordering::SeqCst), 0);

	// Scoped pipe MUST have survived the transient disconnect!
	pipe_io.write_all(b"post").await.unwrap();
	pipe_io.read_exact(&mut buf).await.unwrap();
	assert_eq!(&buf, b"post");
}

#[cfg(madsim)]
#[tokio::test]
async fn resumable_cap_tier2_on_resume_zombie_cleanup_and_offline_revoke() {
	let (a, b) = linked();
	b.set_cap_grace(Duration::from_millis(50));

	let sessions = Arc::new(Mutex::new(HashMap::new()));
	factory::Server::register_endpoints(
		SessionFactory {
			rpc: b.clone().downgrade(),
			sessions: sessions.clone(),
		},
		&b,
	);

	// Register Tier 2 on_resume handler on B
	let resumed_count = Arc::new(AtomicU64::new(0));
	{
		let weak_b = b.clone().downgrade();
		let sessions_r = sessions.clone();
		let resumed_r = resumed_count.clone();
		Session::register_resume(&b, move |from, resume_id| {
			let weak_b = weak_b.clone();
			let sessions_r = sessions_r.clone();
			let resumed_r = resumed_r.clone();
			async move {
				let s = String::from_utf8(resume_id.to_vec()).map_err(|_| RpcError::Expired)?;
				let Some(name) = s.strip_prefix("sess:") else {
					return Err(RpcError::Expired.into());
				};
				if name == "dead" {
					return Err(RpcError::Expired.into());
				}
				resumed_r.fetch_add(1, Ordering::SeqCst);
				let st = SessionState::new(name.to_owned(), weak_b, from);
				let (cap, ctrl) = Session::controlled(TestSession { state: st.clone() });
				*st.ctrl.lock().expect("lock") = Some(ctrl);
				sessions_r.lock().expect("lock").insert(name.to_owned(), st);
				Ok(cap)
			}
		});
	}

	let fac = factory::Client::new(a.remote(2));

	// --- Part A: Tier 2 on_resume after grace expiry + Expired ---
	let sess = fac.create_session("tier2".into()).await.unwrap();
	let st1 = sessions.lock().expect("lock").get("tier2").unwrap().clone();
	let mut ev = sess.events();
	assert_eq!(ev.next().await.unwrap().unwrap(), "e1");
	assert_eq!(ev.next().await.unwrap().unwrap(), "e2");

	a.remove_direct(2);
	b.remove_direct(1);
	// Sleep longer than 50ms grace so Tier 1 expires and releases st1!
	sleep(Duration::from_millis(120)).await;
	assert_eq!(st1.released.load(Ordering::SeqCst), 1);

	// Reconnect -> CapSync invokes Tier 2 on_resume!
	link(&a, &b);
	sleep(Duration::from_millis(40)).await;
	assert_eq!(resumed_count.load(Ordering::SeqCst), 1);
	assert_eq!(sess.ping(5).await.unwrap(), 6);

	// Explicit Session::resume with unknown/dead id -> RpcError::Expired
	let exp_err = Session::resume(&a.remote(2), b"sess:dead".as_slice())
		.await
		.unwrap_err();
	assert!(matches!(exp_err, session::Error::Rpc(RpcError::Expired)));

	// --- Part B: Zombie cleanup of omitted grace cap ---
	b.set_cap_grace(Duration::from_secs(60));
	let keep = fac.create_session("keep".into()).await.unwrap();
	let zombie = fac.create_session("zombie".into()).await.unwrap();
	let st_keep = sessions.lock().expect("lock").get("keep").unwrap().clone();
	let st_zombie = sessions.lock().expect("lock").get("zombie").unwrap().clone();

	a.remove_direct(2);
	b.remove_direct(1);
	sleep(Duration::from_millis(20)).await;
	// Drop `zombie` on client while disconnected!
	drop(zombie);

	// Reconnect -> CapSync sends only `keep`, so `zombie` is immediately released!
	link(&a, &b);
	for _ in 0..100 {
		if st_zombie.released.load(Ordering::SeqCst) >= 1 {
			break;
		}
		sleep(Duration::from_millis(5)).await;
	}
	assert_eq!(st_zombie.released.load(Ordering::SeqCst), 1);
	assert_eq!(st_keep.released.load(Ordering::SeqCst), 0);
	assert_eq!(keep.ping(1).await.unwrap(), 2);

	// --- Part C: Offline typed revocation delivered on CapSync ---
	let mut keep_events = keep.events();
	assert_eq!(keep_events.next().await.unwrap().unwrap(), "e1");
	assert_eq!(keep_events.next().await.unwrap().unwrap(), "e2");

	a.remove_direct(2);
	b.remove_direct(1);
	sleep(Duration::from_millis(20)).await;

	// Server revokes `keep` with typed NoGrant while it sits in the grace table!
	st_keep.revoke(session::Error::NoGrant(NoGrant {
		grant: "offline-grant".into(),
	}));
	for _ in 0..100 {
		if st_keep.released.load(Ordering::SeqCst) >= 1 {
			break;
		}
		sleep(Duration::from_millis(5)).await;
	}
	assert_eq!(st_keep.released.load(Ordering::SeqCst), 1);

	// Reconnect -> CapSync returns Dead(NoGrant) -> resumable stream terminates permanently with NoGrant!
	link(&a, &b);
	let rev_err = keep_events.next().await.expect("error").unwrap_err();
	assert!(
		matches!(rev_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "offline-grant"),
		"expected offline NoGrant on CapSync, got {rev_err:?}"
	);
	let ping_err = keep.ping(1).await.unwrap_err();
	assert!(
		matches!(ping_err, session::Error::NoGrant(NoGrant { ref grant }) if grant == "offline-grant"),
		"expected offline NoGrant on ping, got {ping_err:?}"
	);
}

#[tokio::test]
async fn lag_send_backpressures_coalesce_migrates_and_collection_ready_preserves_reset() {
	use std::time::Duration;
	use bytes::Bytes;
	use crate::CollectionStream;

	// 1. Overflow::Lag(2): checkpoint does not consume a lag slot, and sink.send()
	// waits for space instead of tripping Lagged while push() still lags on overflow.
	{
		let (mut stream, sink) =
			Stream::<(u64, String), RpcError>::channel_with_overflow(Overflow::Lag(2));
		sink.checkpoint(0u64);
		assert_eq!(sink.push((1, "a".into())), PushResult::Ok);
		assert_eq!(sink.push((2, "b".into())), PushResult::Ok);

		let sent = Arc::new(AtomicBool::new(false));
		let sent_bg = sent.clone();
		let send_task = tokio::spawn(async move {
			sink.send((3, "c".into())).await.unwrap();
			sent_bg.store(true, Ordering::SeqCst);
			sink.end();
		});

		#[cfg(madsim)]
		crate::testing::time::sleep(Duration::from_millis(15)).await;
		#[cfg(not(madsim))]
		tokio::time::sleep(Duration::from_millis(15)).await;
		assert!(!sent.load(Ordering::SeqCst));

		stream.ready().await.unwrap();
		assert_eq!(stream.next().await.unwrap().unwrap(), (1, "a".into()));
		send_task.await.unwrap();
		assert!(sent.load(Ordering::SeqCst));
		assert_eq!(stream.next().await.unwrap().unwrap(), (2, "b".into()));
		assert_eq!(stream.next().await.unwrap().unwrap(), (3, "c".into()));
		assert!(stream.next().await.is_none());
	}

	// 2. __with_coalesce migrates pre-return buffered items into the coalesced slot.
	{
		let (stream, sink) = Stream::<(u64, Bytes), RpcError>::channel();
		assert_eq!(sink.push((2, Bytes::from_static(b"hi"))), PushResult::Ok);
		let mut stream = stream.__with_coalesce(16);
		assert_eq!(sink.push((5, Bytes::from_static(b"!!!"))), PushResult::Ok);
		sink.end();
		let (cursor, data) = stream.next().await.unwrap().unwrap();
		assert_eq!(cursor, 5);
		assert_eq!(data, Bytes::from_static(b"hi!!!"));
		assert!(stream.next().await.is_none());
	}

	// 3. CollectionStream::ready() resolves initial snapshot and preserves it for drive().
	{
		let (raw, sink) = CollectionSink::<String, u64, RpcError>::channel();
		sink.send_snapshot(vec![("x".into(), 1), ("y".into(), 2)])
			.await
			.unwrap();
		assert_eq!(sink.upsert("z".into(), 3), PushResult::Ok);
		sink.end();

		let mut col = CollectionStream::__from_stream(raw);
		let snap = col.ready().await.unwrap().expect("initial snapshot");
		assert_eq!(snap, &[("x".to_string(), 1), ("y".to_string(), 2)]);
		let mut map = HashMap::new();
		col.drive(&mut map).await.unwrap();
		assert_eq!(map.get("x"), Some(&1));
		assert_eq!(map.get("y"), Some(&2));
		assert_eq!(map.get("z"), Some(&3));
	}
}
