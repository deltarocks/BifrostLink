use std::collections::{HashMap, hash_map::Entry};
use std::sync::Arc;

use tracing::{debug, warn};

use crate::AddressT;

#[derive(PartialEq, Eq, Clone, Hash, Debug)]
enum Via<Address> {
	Address(Address),
	Direct,
}

#[derive(PartialOrd, Ord, PartialEq, Eq, Clone, Copy, Debug)]
pub struct Rtt(pub u32);

#[derive(PartialEq, Clone, Debug)]
struct Route<Address> {
	rtt: Rtt,
	path: Vec<Address>,
}

fn rank<Address>((via, route): &(&Via<Address>, &Route<Address>)) -> (bool, Rtt, usize) {
	(!matches!(via, Via::Direct), route.rtt, route.path.len())
}

#[derive(Debug, PartialEq)]
pub enum RouteEvent<Address> {
	Reachable(Address),
	Unreachable(Address),
	Advertise {
		neighbor: Address,
		to: Address,
		rtt: Rtt,
		path: Vec<Address>,
	},
	Update {
		neighbor: Address,
		to: Address,
		rtt: Rtt,
		path: Vec<Address>,
	},
	Withdraw {
		neighbor: Address,
		to: Address,
	},
}

struct Neighbor<Address> {
	rtt: Rtt,
	told: HashMap<Address, Route<Address>>,
}

enum Announce {
	New,
	Update,
}

pub type ExportPolicy<Address> =
	Arc<dyn Fn(&Address, &Address, &[Address]) -> bool + Send + Sync + 'static>;

pub struct RouteSet<Address> {
	me: Address,
	neighbors: HashMap<Address, Neighbor<Address>>,
	routes: HashMap<Address, HashMap<Via<Address>, Route<Address>>>,
	export: ExportPolicy<Address>,
}

impl<Address> RouteSet<Address>
where
	Address: AddressT,
{
	pub fn new(me: Address) -> Self {
		Self {
			me,
			neighbors: HashMap::new(),
			routes: HashMap::new(),
			export: Arc::new(|_, _, _| true),
		}
	}

	pub fn set_export(&mut self, export: ExportPolicy<Address>) {
		self.export = export;
	}

	#[must_use]
	pub fn reexport(&mut self, neighbor: Option<&Address>) -> Vec<RouteEvent<Address>> {
		let mut out = Vec::new();
		let neighbors: Vec<Address> = match neighbor {
			Some(neighbor) => vec![neighbor.clone()],
			None => self.neighbors.keys().cloned().collect(),
		};
		let destinations: Vec<Address> = self.routes.keys().cloned().collect();
		for neighbor in &neighbors {
			for to in &destinations {
				self.refresh(neighbor, to, &mut out);
			}
		}
		out
	}

	#[must_use]
	pub fn add_neighbor(&mut self, neighbor: Address, rtt: Rtt) -> Vec<RouteEvent<Address>> {
		let mut out = Vec::new();
		if self.neighbors.contains_key(&neighbor) {
			warn!("neighbor is already added: {neighbor:?}");
			return out;
		}
		self.neighbors.insert(
			neighbor.clone(),
			Neighbor {
				rtt,
				told: HashMap::new(),
			},
		);
		let direct = Route {
			rtt,
			path: vec![neighbor.clone()],
		};
		self.set(neighbor.clone(), Via::Direct, Some(direct), &mut out);
		let destinations: Vec<Address> = self.routes.keys().cloned().collect();
		for to in destinations {
			self.refresh(&neighbor, &to, &mut out);
		}
		out
	}

	#[must_use]
	pub fn remove_neighbor(&mut self, neighbor: Address) -> Vec<RouteEvent<Address>> {
		let mut out = Vec::new();
		if self.neighbors.remove(&neighbor).is_none() {
			return out;
		}
		let via = Via::Address(neighbor.clone());
		let learned: Vec<Address> = self
			.routes
			.iter()
			.filter(|(_, vias)| vias.contains_key(&via))
			.map(|(to, _)| to.clone())
			.collect();
		for to in learned {
			self.set(to, via.clone(), None, &mut out);
		}
		self.set(neighbor, Via::Direct, None, &mut out);
		out
	}

	#[must_use]
	pub fn advertised(
		&mut self,
		from: Address,
		to: Address,
		rtt: Rtt,
		path: Vec<Address>,
	) -> Vec<RouteEvent<Address>> {
		self.learned(from, to, rtt, path, Announce::New)
	}

	#[must_use]
	pub fn updated(
		&mut self,
		from: Address,
		to: Address,
		rtt: Rtt,
		path: Vec<Address>,
	) -> Vec<RouteEvent<Address>> {
		self.learned(from, to, rtt, path, Announce::Update)
	}

	fn learned(
		&mut self,
		from: Address,
		to: Address,
		rtt: Rtt,
		mut path: Vec<Address>,
		announce: Announce,
	) -> Vec<RouteEvent<Address>> {
		let mut out = Vec::new();
		let Some(link) = self.neighbors.get(&from).map(|n| n.rtt) else {
			debug!("route advertised by non-neighbor {from:?}: {to:?}");
			return out;
		};
		if to == self.me {
			warn!("{from:?} advertised a route to us");
			return out;
		}
		let via = Via::Address(from.clone());
		let known = self
			.routes
			.get(&to)
			.is_some_and(|vias| vias.contains_key(&via));
		match (announce, known) {
			(Announce::New, true) => warn!("{from:?} re-advertised known route to {to:?}"),
			(Announce::Update, false) => warn!("{from:?} updated unknown route to {to:?}"),
			_ => {}
		}
		let route = if path.contains(&self.me) {
			warn!("{from:?} advertised a route to {to:?} looping through us");
			None
		} else {
			path.insert(0, from);
			Some(Route {
				rtt: Rtt(link.0.saturating_add(rtt.0)),
				path,
			})
		};
		self.set(to, via, route, &mut out);
		out
	}

	#[must_use]
	pub fn withdrawn(&mut self, from: Address, to: Address) -> Vec<RouteEvent<Address>> {
		let mut out = Vec::new();
		if !self.neighbors.contains_key(&from) {
			debug!("route withdrawn by non-neighbor {from:?}: {to:?}");
			return out;
		}
		let via = Via::Address(from.clone());
		if !self
			.routes
			.get(&to)
			.is_some_and(|vias| vias.contains_key(&via))
		{
			warn!("{from:?} withdrew unknown route to {to:?}");
			return out;
		}
		self.set(to, via, None, &mut out);
		out
	}

	pub fn told(&self, neighbor: &Address, to: &Address) -> Option<(Rtt, Vec<Address>)> {
		let route = self.neighbors.get(neighbor)?.told.get(to)?;
		Some((route.rtt, route.path.clone()))
	}

	pub fn has(&self, address: &Address) -> bool {
		self.routes.contains_key(address)
	}

	pub fn next_hop(&self, to: &Address) -> Option<Address> {
		let (via, _) = self.routes.get(to)?.iter().min_by_key(rank)?;
		Some(match via {
			Via::Direct => to.clone(),
			Via::Address(neighbor) => neighbor.clone(),
		})
	}

	#[cfg(test)]
	pub(crate) fn destinations(&self) -> Vec<Address> {
		self.routes.keys().cloned().collect()
	}

	#[cfg(test)]
	pub(crate) fn told_to(&self, neighbor: &Address) -> Vec<Address> {
		self.neighbors
			.get(neighbor)
			.map(|n| n.told.keys().cloned().collect())
			.unwrap_or_default()
	}

	pub fn learned_from(&self, neighbor: &Address, to: &Address) -> bool {
		self.routes
			.get(to)
			.is_some_and(|vias| vias.contains_key(&Via::Address(neighbor.clone())))
	}

	pub fn may_be_forwarder_for(&self, forwarder: &Address, sender: &Address) -> bool {
		if forwarder == sender {
			return true;
		}
		self.routes
			.get(sender)
			.is_some_and(|vias| vias.contains_key(&Via::Address(forwarder.clone())))
	}

	fn set(
		&mut self,
		to: Address,
		via: Via<Address>,
		route: Option<Route<Address>>,
		out: &mut Vec<RouteEvent<Address>>,
	) {
		let was = self.routes.contains_key(&to);
		match route {
			Some(route) => {
				self.routes
					.entry(to.clone())
					.or_default()
					.insert(via, route);
			}
			None => {
				let Entry::Occupied(mut vias) = self.routes.entry(to.clone()) else {
					return;
				};
				if vias.get_mut().remove(&via).is_none() {
					return;
				}
				if vias.get().is_empty() {
					vias.remove();
				}
			}
		}
		match (was, self.routes.contains_key(&to)) {
			(false, true) => out.push(RouteEvent::Reachable(to.clone())),
			(true, false) => out.push(RouteEvent::Unreachable(to.clone())),
			_ => {}
		}
		let neighbors: Vec<Address> = self.neighbors.keys().cloned().collect();
		for neighbor in neighbors {
			self.refresh(&neighbor, &to, out);
		}
	}

	fn refresh(&mut self, neighbor: &Address, to: &Address, out: &mut Vec<RouteEvent<Address>>) {
		if !self.neighbors.contains_key(neighbor) {
			return;
		}
		let want = self
			.routes
			.get(to)
			.and_then(|vias| {
				vias.iter()
					.filter(|(_, route)| !route.path.contains(neighbor))
					.min_by_key(rank)
					.map(|(_, route)| route.clone())
			})
			.filter(|want| (self.export)(neighbor, to, &want.path));
		let Some(state) = self.neighbors.get_mut(neighbor) else {
			return;
		};
		match want {
			Some(want) => {
				let event = match state.told.insert(to.clone(), want.clone()) {
					Some(told) if told == want => return,
					Some(_) => RouteEvent::Update {
						neighbor: neighbor.clone(),
						to: to.clone(),
						rtt: want.rtt,
						path: want.path,
					},
					None => RouteEvent::Advertise {
						neighbor: neighbor.clone(),
						to: to.clone(),
						rtt: want.rtt,
						path: want.path,
					},
				};
				out.push(event);
			}
			None => {
				if state.told.remove(to).is_some() {
					out.push(RouteEvent::Withdraw {
						neighbor: neighbor.clone(),
						to: to.clone(),
					});
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use std::collections::{HashMap, HashSet, VecDeque};

	use super::{RouteEvent, RouteSet, Rtt};

	struct Net {
		sets: HashMap<u32, RouteSet<u32>>,
		links: HashSet<(u32, u32)>,
		queue: VecDeque<(u32, RouteEvent<u32>)>,
	}
	impl Net {
		fn new(nodes: impl IntoIterator<Item = u32>) -> Self {
			Self {
				sets: nodes.into_iter().map(|n| (n, RouteSet::new(n))).collect(),
				links: HashSet::new(),
				queue: VecDeque::new(),
			}
		}
		fn set(&mut self, node: u32) -> &mut RouteSet<u32> {
			self.sets.get_mut(&node).expect("known node")
		}
		fn push(&mut self, from: u32, events: Vec<RouteEvent<u32>>) {
			self.queue.extend(events.into_iter().map(|e| (from, e)));
		}
		fn link(&mut self, a: u32, b: u32, rtt: u32) {
			self.links.insert((a.min(b), a.max(b)));
			let events = self.set(a).add_neighbor(b, Rtt(rtt));
			self.push(a, events);
			let events = self.set(b).add_neighbor(a, Rtt(rtt));
			self.push(b, events);
			self.run();
		}
		fn unlink(&mut self, a: u32, b: u32) {
			self.links.remove(&(a.min(b), a.max(b)));
			let events = self.set(a).remove_neighbor(b);
			self.push(a, events);
			let events = self.set(b).remove_neighbor(a);
			self.push(b, events);
			self.run();
		}
		fn run(&mut self) {
			let mut steps = 0;
			while let Some((from, event)) = self.queue.pop_front() {
				steps += 1;
				assert!(steps < 100_000, "routing did not converge");
				let (at, events) = match event {
					RouteEvent::Advertise {
						neighbor,
						to,
						rtt,
						path,
					} => (neighbor, self.set(neighbor).advertised(from, to, rtt, path)),
					RouteEvent::Update {
						neighbor,
						to,
						rtt,
						path,
					} => (neighbor, self.set(neighbor).updated(from, to, rtt, path)),
					RouteEvent::Withdraw { neighbor, to } => {
						(neighbor, self.set(neighbor).withdrawn(from, to))
					}
					RouteEvent::Reachable(_) | RouteEvent::Unreachable(_) => continue,
				};
				self.push(at, events);
			}
		}
		fn reaches(&self, at: u32, to: u32) -> bool {
			self.sets[&at].has(&to)
		}
		fn hop(&self, at: u32, to: u32) -> Option<u32> {
			self.sets[&at].next_hop(&to)
		}
		fn rtt(&self, at: u32, to: u32) -> Option<Rtt> {
			let set = &self.sets[&at];
			set.routes
				.get(&to)?
				.iter()
				.min_by_key(super::rank)
				.map(|(_, r)| r.rtt)
		}
		fn connected(&self, at: u32, to: u32) -> bool {
			let mut seen = HashSet::from([at]);
			let mut queue = VecDeque::from([at]);
			while let Some(n) = queue.pop_front() {
				for &(a, b) in &self.links {
					let next = if a == n {
						b
					} else if b == n {
						a
					} else {
						continue;
					};
					if seen.insert(next) {
						queue.push_back(next);
					}
				}
			}
			at != to && seen.contains(&to)
		}
		fn walk(&self, at: u32, to: u32) -> Vec<u32> {
			let mut path = vec![at];
			let mut current = at;
			while current != to {
				let next = self
					.hop(current, to)
					.unwrap_or_else(|| panic!("{current} has no hop to {to}: {path:?}"));
				assert!(
					self.links.contains(&(current.min(next), current.max(next))),
					"{current} forwards to non-neighbor {next}"
				);
				assert!(!path.contains(&next), "forwarding loop: {path:?} -> {next}");
				path.push(next);
				current = next;
			}
			path
		}
		fn check(&self) {
			let nodes: Vec<u32> = self.sets.keys().copied().collect();
			for &at in &nodes {
				assert!(!self.reaches(at, at), "{at} routes to itself");
				for &to in &nodes {
					if at == to {
						continue;
					}
					assert_eq!(
						self.reaches(at, to),
						self.connected(at, to),
						"{at} -> {to} reachability"
					);
					if self.reaches(at, to) {
						self.walk(at, to);
					}
				}
			}
		}
	}

	#[test]
	fn told_state_drives_add_update_withdraw() {
		let mut set = RouteSet::new(1u32);
		let _ = set.add_neighbor(2, Rtt(1));
		let _ = set.add_neighbor(3, Rtt(1));
		assert_eq!(
			set.advertised(2, 9, Rtt(5), vec![9]),
			vec![
				RouteEvent::Reachable(9),
				RouteEvent::Advertise {
					neighbor: 3,
					to: 9,
					rtt: Rtt(6),
					path: vec![2, 9],
				},
			]
		);
		assert_eq!(
			set.updated(2, 9, Rtt(7), vec![9]),
			vec![RouteEvent::Update {
				neighbor: 3,
				to: 9,
				rtt: Rtt(8),
				path: vec![2, 9],
			}]
		);
		assert_eq!(set.updated(2, 9, Rtt(7), vec![9]), vec![]);
		assert_eq!(
			set.withdrawn(2, 9),
			vec![
				RouteEvent::Unreachable(9),
				RouteEvent::Withdraw { neighbor: 3, to: 9 },
			]
		);
		assert_eq!(set.withdrawn(2, 9), vec![]);
	}

	#[test]
	fn dropped_link_takes_subtree() {
		let mut net = Net::new(1..=3);
		net.link(1, 2, 0);
		net.link(1, 3, 0);
		net.check();
		net.unlink(1, 3);
		net.check();
		assert!(!net.reaches(3, 2));
	}

	#[test]
	fn vanished_node_leaves_cycle() {
		let mut net = Net::new(1..=4);
		net.link(1, 2, 0);
		net.link(2, 3, 0);
		net.link(3, 1, 0);
		net.link(4, 1, 0);
		net.check();
		net.unlink(4, 1);
		net.check();
		assert!(!net.reaches(1, 4) && !net.reaches(2, 4) && !net.reaches(3, 4));
	}

	#[test]
	fn vanished_node_leaves_square() {
		let mut net = Net::new(1..=5);
		net.link(1, 2, 0);
		net.link(2, 3, 0);
		net.link(3, 4, 0);
		net.link(4, 1, 0);
		net.link(5, 1, 0);
		net.check();
		net.unlink(5, 1);
		net.check();
	}

	#[test]
	fn routes_through_dropped_neighbor_are_forgotten() {
		let mut net = Net::new(1..=3);
		net.link(1, 2, 0);
		net.link(2, 3, 0);
		net.link(3, 1, 0);
		net.unlink(1, 2);
		net.check();
		assert_eq!(net.walk(1, 2), vec![1, 3, 2]);
		net.unlink(1, 3);
		net.check();
		assert!(net.sets[&1].routes.is_empty());
	}

	#[test]
	fn cost_adds_up_along_path() {
		let mut net = Net::new(1..=3);
		net.link(1, 2, 10);
		net.link(2, 3, 10);
		assert_eq!(net.rtt(1, 3), Some(Rtt(20)));
	}

	#[test]
	fn cheaper_path_wins() {
		let mut net = Net::new(1..=4);
		net.link(1, 2, 1);
		net.link(2, 4, 1);
		net.link(1, 3, 1);
		net.link(3, 4, 50);
		assert_eq!(net.walk(1, 4), vec![1, 2, 4]);
		net.unlink(2, 4);
		net.check();
		assert_eq!(net.walk(1, 4), vec![1, 3, 4]);
		assert_eq!(net.rtt(1, 4), Some(Rtt(51)));
	}

	#[test]
	fn shorter_path_wins_on_equal_cost() {
		let mut net = Net::new(1..=5);
		net.link(1, 2, 0);
		net.link(2, 3, 0);
		net.link(3, 4, 0);
		net.link(1, 5, 0);
		net.link(5, 4, 0);
		assert_eq!(net.walk(1, 4), vec![1, 5, 4]);
	}

	#[test]
	fn random_churn_stays_consistent() {
		let nodes = 6u32;
		let mut net = Net::new(1..=nodes);
		let mut seed = 0x2545f491u32;
		for _ in 0..300 {
			seed ^= seed << 13;
			seed ^= seed >> 17;
			seed ^= seed << 5;
			let a = seed % nodes + 1;
			let b = (seed / nodes) % nodes + 1;
			if a == b {
				continue;
			}
			if net.links.contains(&(a.min(b), a.max(b))) {
				net.unlink(a, b);
			} else {
				net.link(a, b, (seed >> 20) % 4);
			}
			net.check();
		}
	}
}
