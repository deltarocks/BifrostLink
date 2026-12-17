use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng as _};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
#[cfg(not(madsim))]
use tokio::time::{sleep, timeout};

use crate::link::TableState;
use crate::testing::TestConfig;
use crate::testing::generated::test::pinger;
#[cfg(madsim)]
use crate::testing::time::{sleep, timeout};
use crate::{Config as _, Port, Reachability, Rpc, Rtt};

mod scenarios;

const CHANNEL: u64 = 7;
const SETTLE: Duration = Duration::from_secs(5);
const PROBE: Duration = Duration::from_secs(2);

pub(crate) struct LinkState<A> {
	pub(crate) table: TableState<A>,
	pub(crate) acks: usize,
	pub(crate) told: Vec<A>,
	pub(crate) closed: bool,
}

pub(crate) struct NodeState<A> {
	pub(crate) links: HashMap<A, LinkState<A>>,
	pub(crate) routes: Vec<A>,
	pub(crate) next_hops: HashMap<A, A>,
	pub(crate) parked: Vec<A>,
}

pub(crate) fn seeds(plain_runs: u64) -> Vec<u64> {
	#[cfg(madsim)]
	{
		let _ = plain_runs;
		vec![madsim::runtime::Handle::current().seed()]
	}
	#[cfg(not(madsim))]
	{
		if let Ok(seed) = std::env::var("SIM_SEED") {
			return vec![seed.parse().expect("SIM_SEED should be a number")];
		}
		let base: u64 = rand::random();
		(0..plain_runs).map(|i| base.wrapping_add(i)).collect()
	}
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Kind {
	Request,
	Notification,
	Datagram,
}

fn pack(origin: u32, dest: u32, id: u32) -> u64 {
	(u64::from(origin) << 48) | (u64::from(dest) << 32) | u64::from(id)
}

fn unpack(value: u64) -> (u32, u32, u32) {
	(
		(value >> 48) as u32,
		((value >> 32) & 0xffff) as u32,
		value as u32,
	)
}

#[derive(Default)]
struct Log {
	violations: Vec<String>,
	delivered: HashSet<(Kind, u32)>,
	completed: HashSet<u32>,
	stats: BTreeMap<&'static str, usize>,
}

impl Log {
	fn count(&mut self, what: &'static str) {
		*self.stats.entry(what).or_default() += 1;
	}

	fn arrived(&mut self, kind: Kind, me: u32, from: u32, value: u64) {
		let (origin, dest, id) = unpack(value);
		if from != origin || me != dest {
			self.violations.push(format!(
				"{kind:?} {id} sent from {origin} to {dest} arrived at {me} as if from {from}"
			));
		}
		if !self.delivered.insert((kind, id)) {
			self.violations.push(format!(
				"{kind:?} {id} from {origin} to {dest} was delivered twice"
			));
		}
		self.count(match kind {
			Kind::Request => "requests delivered",
			Kind::Notification => "notifications delivered",
			Kind::Datagram => "datagrams delivered",
		});
	}
}

type SharedLog = Arc<Mutex<Log>>;

struct Server {
	me: u32,
	log: SharedLog,
}

impl pinger::Server<TestConfig> for Server {
	async fn ping(&self, from: u32, value: u64) -> Result<u64, pinger::Error> {
		let mut log = self.log.lock().expect("log");
		log.arrived(Kind::Request, self.me, from, value);
		Ok(value + 1)
	}

	async fn seen(&self, from: u32, value: u64) {
		let mut log = self.log.lock().expect("log");
		log.arrived(Kind::Notification, self.me, from, value);
	}
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Profile {
	pub(crate) max: Duration,
	pub(crate) stall: f64,
	pub(crate) stall_max: Duration,
}

impl Profile {
	fn delay(&self, rng: &mut StdRng) -> Duration {
		let max = if rng.random_bool(self.stall) {
			self.stall_max
		} else {
			self.max
		};
		if max.is_zero() {
			return Duration::ZERO;
		}
		rng.random_range(Duration::ZERO..=max)
	}
}

fn side(
	mut rng: StdRng,
	profile: Profile,
	out: UnboundedSender<Bytes>,
	mut incoming: UnboundedReceiver<Bytes>,
) -> Port {
	Port::new(move |mut rx, tx| async move {
		let up = async move {
			while let Some(message) = rx.recv().await {
				let delay = profile.delay(&mut rng);
				if !delay.is_zero() {
					sleep(delay).await;
				}
				if out.send(message).is_err() {
					break;
				}
			}
		};
		let down = async move {
			while let Some(message) = incoming.recv().await {
				if tx.send(message).await.is_err() {
					break;
				}
			}
		};
		tokio::select! {
			biased;
			_ = up => {}
			_ = down => {}
		}
	})
}

fn ports(rng: &mut StdRng, profile: Profile) -> (Port, Port) {
	let (a_out, a_in) = unbounded_channel();
	let (b_out, b_in) = unbounded_channel();
	let a = side(StdRng::seed_from_u64(rng.random()), profile, a_out, b_in);
	let b = side(StdRng::seed_from_u64(rng.random()), profile, b_out, a_in);
	(a, b)
}

fn key(a: u32, b: u32) -> (u32, u32) {
	(a.min(b), a.max(b))
}

#[derive(Clone, Copy)]
struct Edge {
	profile: Profile,
	capacity: u16,
}

struct Issued {
	id: u32,
	from: u32,
	to: u32,
}

pub(crate) struct World {
	name: &'static str,
	seed: u64,
	pub(crate) rng: StdRng,
	nodes: BTreeMap<u32, Rpc<TestConfig>>,
	edges: BTreeMap<(u32, u32), Edge>,
	log: SharedLog,
	next_id: u32,
	issued: Vec<Issued>,
	tasks: Vec<JoinHandle<()>>,
	hidden: Arc<Mutex<BTreeSet<(u32, u32, u32)>>>,
	reachability: BTreeMap<u32, UnboundedReceiver<(u32, Reachability)>>,
}

impl World {
	pub(crate) fn new(name: &'static str, seed: u64) -> Self {
		Self {
			name,
			seed,
			rng: StdRng::seed_from_u64(seed),
			nodes: BTreeMap::new(),
			edges: BTreeMap::new(),
			log: SharedLog::default(),
			next_id: 0,
			issued: Vec::new(),
			tasks: Vec::new(),
			hidden: Default::default(),
			reachability: BTreeMap::new(),
		}
	}

	pub(crate) fn add_node(&mut self, me: u32) {
		let rpc = Rpc::<TestConfig>::new(me);
		self.reachability.insert(me, rpc.reachability());
		pinger::Server::register_endpoints(
			Server {
				me,
				log: self.log.clone(),
			},
			&rpc,
		);
		let log = self.log.clone();
		rpc.on_datagram(CHANNEL, move |from, payload: Bytes| {
			let mut log = log.lock().expect("log");
			match <[u8; 8]>::try_from(&payload[..]) {
				Ok(bytes) => log.arrived(Kind::Datagram, me, from, u64::from_be_bytes(bytes)),
				Err(_) => log.violations.push(format!(
					"datagram of {} bytes arrived at {me}",
					payload.len()
				)),
			}
		});
		let hidden = self.hidden.clone();
		rpc.set_export_filter(move |neighbor, to, _path| {
			!hidden
				.lock()
				.expect("hidden")
				.contains(&(me, *neighbor, *to))
		});
		self.nodes.insert(me, rpc);
	}

	pub(crate) fn toggle_export(&mut self, at: u32, neighbor: u32, to: u32) {
		{
			let mut hidden = self.hidden.lock().expect("hidden");
			if !hidden.remove(&(at, neighbor, to)) {
				hidden.insert((at, neighbor, to));
			}
		}
		self.nodes[&at].reexport(Some(&neighbor));
	}

	pub(crate) fn export_all(&mut self) {
		self.hidden.lock().expect("hidden").clear();
		for rpc in self.nodes.values() {
			rpc.reexport(None);
		}
	}

	pub(crate) fn node_ids(&self) -> Vec<u32> {
		self.nodes.keys().copied().collect()
	}

	pub(crate) fn edge_list(&self) -> Vec<(u32, u32)> {
		self.edges.keys().copied().collect()
	}

	pub(crate) fn linked(&self, a: u32, b: u32) -> bool {
		self.edges.contains_key(&key(a, b))
	}

	pub(crate) fn link(&mut self, a: u32, b: u32, profile: Profile, capacity: u16) {
		if a == b || self.linked(a, b) {
			return;
		}
		let (pa, pb) = ports(&mut self.rng, profile);
		let rtt = Rtt(self.rng.random_range(1..=5));
		for (me, peer, port) in [(a, b, pa), (b, a, pb)] {
			let rpc = &self.nodes[&me];
			rpc.set_index_capacity(capacity);
			if let Err(refused) = rpc.add_direct(peer, port, rtt) {
				rpc.replace_direct(peer, refused.0, rtt);
				self.log
					.lock()
					.expect("log")
					.count("stale connections replaced");
			}
		}
		self.edges.insert(key(a, b), Edge { profile, capacity });
	}

	pub(crate) fn unlink(&mut self, a: u32, b: u32) {
		if self.edges.remove(&key(a, b)).is_some() {
			self.nodes[&a].remove_direct(b);
			self.nodes[&b].remove_direct(a);
		}
	}

	pub(crate) fn drop_side(&mut self, a: u32, b: u32) {
		if self.edges.remove(&key(a, b)).is_some() {
			self.nodes[&a].remove_direct(b);
		}
	}

	pub(crate) fn reconnect(&mut self, a: u32, b: u32) {
		let Some(edge) = self.edges.get(&key(a, b)).copied() else {
			return;
		};
		self.drop_side(a, b);
		self.link(a, b, edge.profile, edge.capacity);
	}

	pub(crate) fn relink(&mut self, a: u32, b: u32) {
		let Some(edge) = self.edges.get(&key(a, b)).copied() else {
			return;
		};
		self.unlink(a, b);
		self.link(a, b, edge.profile, edge.capacity);
	}

	fn next_id(&mut self) -> u32 {
		self.next_id += 1;
		self.next_id
	}

	pub(crate) fn request(&mut self, from: u32, to: u32) {
		let id = self.next_id();
		let value = pack(from, to, id);
		let client = pinger::Client::new(self.nodes[&from].remote(to));
		let log = self.log.clone();
		self.issued.push(Issued { id, from, to });
		self.tasks.push(tokio::spawn(async move {
			let result = client.ping(value).await;
			let mut log = log.lock().expect("log");
			log.completed.insert(id);
			match result {
				Ok(answer) if answer == value + 1 => log.count("requests answered"),
				Ok(answer) => log.violations.push(format!(
					"request {id} from {from} to {to} got the answer {answer:#x}"
				)),
				Err(_) => log.count("requests failed"),
			}
		}));
	}

	pub(crate) fn notify(&mut self, from: u32, to: u32) {
		let id = self.next_id();
		let client = pinger::Client::new(self.nodes[&from].remote(to));
		let sent = client.seen(pack(from, to, id)).is_ok();
		let mut log = self.log.lock().expect("log");
		log.count(if sent {
			"notifications sent"
		} else {
			"notifications refused"
		});
	}

	pub(crate) fn datagram(&mut self, from: u32, to: u32) {
		let id = self.next_id();
		let payload = pack(from, to, id).to_be_bytes();
		let sent = self.nodes[&from].remote(to).datagram(CHANNEL, &payload);
		let mut log = self.log.lock().expect("log");
		log.count(if sent {
			"datagrams sent"
		} else {
			"datagrams not sent"
		});
	}

	pub(crate) async fn pause(&mut self, max: Duration) {
		let delay = self.rng.random_range(Duration::ZERO..=max);
		if !delay.is_zero() {
			sleep(delay).await;
		}
	}

	fn neighbors(&self, node: u32) -> BTreeSet<u32> {
		self.edges
			.keys()
			.filter_map(|(a, b)| match node {
				n if n == *a => Some(*b),
				n if n == *b => Some(*a),
				_ => None,
			})
			.collect()
	}

	fn component(&self, node: u32) -> BTreeSet<u32> {
		let mut seen = BTreeSet::from([node]);
		let mut queue = VecDeque::from([node]);
		while let Some(at) = queue.pop_front() {
			for next in self.neighbors(at) {
				if seen.insert(next) {
					queue.push_back(next);
				}
			}
		}
		seen.remove(&node);
		seen
	}

	fn fully_indexed(&self) -> bool {
		self.edges
			.values()
			.all(|edge| usize::from(edge.capacity) >= self.nodes.len())
	}

	fn capacity(&self, a: u32, b: u32) -> u16 {
		self.edges[&key(a, b)].capacity
	}

	fn exports(&self, at: u32, neighbor: u32, to: u32) -> bool {
		TestConfig::export_route(&at, &neighbor, &to, &[])
			&& !self
				.hidden
				.lock()
				.expect("hidden")
				.contains(&(at, neighbor, to))
	}

	fn passes(&self, at: u32, neighbor: u32, to: u32) -> bool {
		self.exports(at, neighbor, to) && TestConfig::import_route(&neighbor, &at, &to, &[])
	}

	fn unrestricted(&self, to: u32) -> bool {
		self.edges
			.keys()
			.filter(|(a, b)| *a != to && *b != to)
			.all(|(a, b)| self.passes(*a, *b, to) && self.passes(*b, *a, to))
	}

	fn reachable(&self) -> BTreeMap<u32, BTreeSet<u32>> {
		let mut reachable: BTreeMap<u32, BTreeSet<u32>> = self
			.nodes
			.keys()
			.map(|node| (*node, BTreeSet::new()))
			.collect();
		for to in self.nodes.keys().copied() {
			let mut seen = self.neighbors(to);
			let mut queue: VecDeque<u32> = seen.iter().copied().collect();
			while let Some(at) = queue.pop_front() {
				for next in self.neighbors(at) {
					if next != to && !seen.contains(&next) && self.passes(at, next, to) {
						seen.insert(next);
						queue.push_back(next);
					}
				}
			}
			for from in seen {
				reachable.get_mut(&from).expect("node").insert(to);
			}
		}
		reachable
	}

	fn delivers(&self, states: &BTreeMap<u32, NodeState<u32>>, from: u32, to: u32) -> bool {
		let mut at = from;
		for _ in 0..=self.nodes.len() {
			let Some(next) = states[&at].next_hops.get(&to).copied() else {
				return false;
			};
			if at != from {
				let indexed = states[&at]
					.links
					.get(&next)
					.is_some_and(|link| link.table.live.values().any(|known| *known == from));
				if !indexed || !TestConfig::import_route(&next, &at, &from, &[]) {
					return false;
				}
			}
			if next == to {
				return true;
			}
			at = next;
		}
		false
	}

	fn check_links(&self, states: &BTreeMap<u32, NodeState<u32>>, problems: &mut Vec<String>) {
		for (a, state) in states {
			let expected = self.neighbors(*a);
			let actual: BTreeSet<u32> = state.links.keys().copied().collect();
			if expected != actual {
				problems.push(format!(
					"{a} is linked to {actual:?} instead of {expected:?}"
				));
			}
			for (b, link) in &state.links {
				if !expected.contains(b) {
					continue;
				}
				let table = &link.table;
				for to in &link.told {
					if !self.exports(*a, *b, *to) {
						problems.push(format!("{a}->{b}: told {to}, which policy hides"));
					}
				}
				if link.closed {
					problems.push(format!("{a}->{b}: the connection is closed"));
				}
				if table.draining != 0 {
					problems.push(format!("{a}->{b}: {} indexes still drain", table.draining));
				}
				if link.acks != 0 {
					problems.push(format!("{a}->{b}: {} withdrawals are not acked", link.acks));
				}
				let live: BTreeSet<u32> = table.live.values().copied().collect();
				let waiting: BTreeSet<u32> = table.waiting.iter().copied().collect();
				let told: BTreeSet<u32> = link.told.iter().copied().collect();
				if live.len() != table.live.len() {
					problems.push(format!(
						"{a}->{b}: one address has two indexes: {:?}",
						table.live
					));
				}
				if !live.is_disjoint(&waiting) || &live | &waiting != told {
					problems.push(format!(
						"{a}->{b}: told {told:?}, but indexed {live:?} and waiting {waiting:?}"
					));
				}
				if !waiting.is_empty() && table.live.len() < usize::from(self.capacity(*a, *b)) {
					problems.push(format!(
						"{a}->{b}: {waiting:?} wait while only {} of {} indexes are used",
						table.live.len(),
						self.capacity(*a, *b)
					));
				}
				let Some(other) = states.get(b).and_then(|s| s.links.get(a)) else {
					continue;
				};
				if other.table.learned != table.live {
					problems.push(format!(
						"{b} learned {:?} from {a}, which indexed {:?}",
						other.table.learned, table.live
					));
				}
			}
		}
	}

	fn check_routes(
		&self,
		states: &BTreeMap<u32, NodeState<u32>>,
		reachable: &BTreeMap<u32, BTreeSet<u32>>,
		problems: &mut Vec<String>,
	) {
		let full = self.fully_indexed();
		for (a, state) in states {
			let component = self.component(*a);
			let allowed = &reachable[a];
			let routes: BTreeSet<u32> = state.routes.iter().copied().collect();
			if !routes.is_subset(&component) {
				problems.push(format!(
					"{a} has routes to {:?} outside of its component {component:?}",
					&routes - &component
				));
			}
			let refused = &(&routes & &component) - allowed;
			if !refused.is_empty() {
				problems.push(format!(
					"{a} has routes to {refused:?}, which policy keeps from it"
				));
			}
			let missing = allowed - &routes;
			if full && !missing.is_empty() {
				problems.push(format!(
					"{a} has no routes to {missing:?}, which policy allows"
				));
			}
			let parked: BTreeSet<u32> = state.parked.iter().copied().collect();
			if !parked.is_disjoint(&routes) {
				problems.push(format!(
					"{a} holds messages for reachable {:?}",
					&parked & &routes
				));
			}
			for to in &routes {
				let mut at = *a;
				for hop in 0.. {
					let Some(next) = states[&at].next_hops.get(to).copied() else {
						problems.push(format!("{a}->{to}: {at} has no next hop"));
						break;
					};
					if !self.linked(at, next) {
						problems.push(format!("{a}->{to}: {at} forwards to non-neighbor {next}"));
						break;
					}
					if next != *to && !self.passes(next, at, *to) {
						problems.push(format!(
							"{a}->{to}: {at} forwards through {next}, which may not offer it"
						));
						break;
					}
					if next == *to {
						break;
					}
					if hop > self.nodes.len() {
						problems.push(format!("{a}->{to}: forwarding loop"));
						break;
					}
					at = next;
				}
			}
		}
	}

	async fn probe(&mut self, states: &BTreeMap<u32, NodeState<u32>>, problems: &mut Vec<String>) {
		let full = self.fully_indexed();
		let mut probes = Vec::new();
		for from in states.keys().copied() {
			for to in self.component(from) {
				let delivers = self.delivers(states, from, to) && self.delivers(states, to, from);
				if full && !delivers && self.unrestricted(from) && self.unrestricted(to) {
					problems.push(format!(
						"probe {from}->{to} can't be delivered, though no policy covers either end"
					));
				}
				let id = self.next_id();
				let value = pack(from, to, id);
				let client = pinger::Client::new(self.nodes[&from].remote(to));
				probes.push(async move {
					let result = timeout(PROBE, client.ping(value)).await;
					(from, to, value, delivers, result)
				});
			}
		}
		for (from, to, value, delivers, result) in futures::future::join_all(probes).await {
			match (result, delivers) {
				(Ok(Ok(answer)), _) if answer != value + 1 => {
					problems.push(format!("probe {from}->{to} got the answer {answer:#x}"))
				}
				(Ok(Ok(_)), true) => self.log.lock().expect("log").count("probes answered"),
				(Ok(Ok(_)), false) => problems.push(format!(
					"probe {from}->{to} was answered, though routes and indexes can't carry it"
				)),
				(Ok(Err(e)), true) => problems.push(format!("probe {from}->{to} failed: {e}")),
				(Err(_), true) => problems.push(format!("probe {from}->{to} got no answer")),
				(_, false) => self.log.lock().expect("log").count("probes refused"),
			}
		}
	}

	fn check_reachability(
		&mut self,
		states: &BTreeMap<u32, NodeState<u32>>,
		problems: &mut Vec<String>,
	) {
		for (me, events) in &mut self.reachability {
			let mut reported = BTreeMap::new();
			while let Ok((to, up)) = events.try_recv() {
				let state = match up {
					Reachability::Reachable => "reachable",
					Reachability::Unreachable => "unreachable",
				};
				if to == *me {
					problems.push(format!("{me} reported itself {state}"));
				}
				if reported.insert(to, up).unwrap_or(Reachability::Unreachable) == up {
					problems.push(format!("{me} reported {to} {state} twice in a row"));
				}
			}
			let reachable: BTreeSet<u32> = reported
				.into_iter()
				.filter(|(_, up)| *up == Reachability::Reachable)
				.map(|(to, _)| to)
				.collect();
			let routes: BTreeSet<u32> = states[me].routes.iter().copied().collect();
			if reachable != routes {
				problems.push(format!(
					"{me} reported {reachable:?} reachable, but has routes to {routes:?}"
				));
			}
		}
	}

	pub(crate) async fn check(mut self) {
		sleep(SETTLE).await;
		let states: BTreeMap<u32, NodeState<u32>> = self
			.nodes
			.iter()
			.map(|(id, rpc)| (*id, rpc.sim_state()))
			.collect();
		let mut problems = Vec::new();
		let reachable = self.reachable();
		self.check_links(&states, &mut problems);
		self.check_routes(&states, &reachable, &mut problems);
		self.check_reachability(&states, &mut problems);
		self.probe(&states, &mut problems).await;
		for task in self.tasks.drain(..) {
			task.abort();
		}
		let log = std::mem::take(&mut *self.log.lock().expect("log"));
		let hung = self
			.issued
			.iter()
			.filter(|issued| !log.completed.contains(&issued.id))
			.filter(|issued| states[&issued.from].routes.contains(&issued.to))
			.count();
		let mut stats = log.stats;
		stats.insert("requests lost while the target stayed reachable", hung);
		stats.insert("fully indexed", usize::from(self.fully_indexed()));
		stats.insert(
			"filters in force",
			self.hidden.lock().expect("hidden").len(),
		);
		eprintln!("{} seed {}: {stats:?}", self.name, self.seed);
		problems.extend(log.violations);
		assert!(
			problems.is_empty(),
			"{} seed {} found {} problems:\n{}\nedges: {:?}\nstats: {stats:?}",
			self.name,
			self.seed,
			problems.len(),
			problems.join("\n"),
			self.edges.keys().collect::<Vec<_>>(),
		);
	}
}
