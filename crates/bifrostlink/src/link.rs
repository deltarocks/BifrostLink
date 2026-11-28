use std::collections::{HashMap, VecDeque};

pub(crate) const PEER: u16 = 0;
pub(crate) const CAPACITY: u16 = u16::MAX;

struct Slot<Address> {
	address: Address,
	draining: bool,
}

pub(crate) struct LinkTable<Address> {
	capacity: u16,
	unused: u16,
	free: Vec<u16>,
	mine: HashMap<Address, u16>,
	slots: HashMap<u16, Slot<Address>>,
	waiting: VecDeque<Address>,
	theirs: HashMap<Address, u16>,
	learned: HashMap<u16, Address>,
}

impl<Address> LinkTable<Address>
where
	Address: Clone + std::hash::Hash + Eq,
{
	pub(crate) fn new(capacity: u16) -> Self {
		Self {
			capacity,
			unused: 1,
			free: Vec::new(),
			mine: HashMap::new(),
			slots: HashMap::new(),
			waiting: VecDeque::new(),
			theirs: HashMap::new(),
			learned: HashMap::new(),
		}
	}

	fn allocate(&mut self) -> Option<u16> {
		if let Some(index) = self.free.pop() {
			return Some(index);
		}
		if self.unused == PEER || self.unused > self.capacity {
			return None;
		}
		let index = self.unused;
		self.unused = self.unused.wrapping_add(1);
		Some(index)
	}

	fn occupy(&mut self, index: u16, to: Address) {
		self.mine.insert(to.clone(), index);
		self.slots.insert(
			index,
			Slot {
				address: to,
				draining: false,
			},
		);
	}

	pub(crate) fn assign(&mut self, to: Address) -> Option<u16> {
		if let Some(index) = self.mine.get(&to) {
			return Some(*index);
		}
		let Some(index) = self.allocate() else {
			if !self.waiting.contains(&to) {
				self.waiting.push_back(to);
			}
			return None;
		};
		self.occupy(index, to);
		Some(index)
	}

	pub(crate) fn assigned(&self, to: &Address) -> Option<u16> {
		self.mine.get(to).copied()
	}

	pub(crate) fn withdraw(&mut self, to: &Address) -> Option<u16> {
		self.waiting.retain(|waiting| waiting != to);
		let index = self.mine.remove(to)?;
		self.slots.get_mut(&index).expect("assigned").draining = true;
		Some(index)
	}

	pub(crate) fn release(&mut self, index: u16) -> Option<(Address, u16)> {
		if !self.slots.get(&index).is_some_and(|slot| slot.draining) {
			return None;
		}
		self.slots.remove(&index);
		let Some(to) = self.waiting.pop_front() else {
			self.free.push(index);
			return None;
		};
		self.occupy(index, to.clone());
		Some((to, index))
	}

	pub(crate) fn addressed(&self, index: u16) -> Option<&Address> {
		self.slots.get(&index).map(|slot| &slot.address)
	}

	pub(crate) fn learn(&mut self, index: u16, to: Address) -> bool {
		if index == PEER || self.learned.contains_key(&index) || self.theirs.contains_key(&to) {
			return false;
		}
		self.theirs.insert(to.clone(), index);
		self.learned.insert(index, to);
		true
	}

	pub(crate) fn learned(&self, index: u16) -> Option<&Address> {
		self.learned.get(&index)
	}

	pub(crate) fn forget(&mut self, index: u16) -> Option<Address> {
		let to = self.learned.remove(&index)?;
		self.theirs.remove(&to);
		Some(to)
	}

	pub(crate) fn via(&self, to: &Address) -> Option<u16> {
		self.theirs.get(to).copied()
	}

	#[cfg(test)]
	pub(crate) fn state(&self) -> TableState<Address> {
		TableState {
			live: self
				.slots
				.iter()
				.filter(|(_, slot)| !slot.draining)
				.map(|(index, slot)| (*index, slot.address.clone()))
				.collect(),
			draining: self.slots.values().filter(|slot| slot.draining).count(),
			waiting: self.waiting.iter().cloned().collect(),
			learned: self
				.learned
				.iter()
				.map(|(index, to)| (*index, to.clone()))
				.collect(),
		}
	}
}

#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct TableState<Address> {
	pub(crate) live: std::collections::BTreeMap<u16, Address>,
	pub(crate) draining: usize,
	pub(crate) waiting: Vec<Address>,
	pub(crate) learned: std::collections::BTreeMap<u16, Address>,
}

#[cfg(test)]
mod tests {
	use super::LinkTable;

	#[test]
	fn index_is_reused_only_after_release() {
		let mut table = LinkTable::new(2);
		assert_eq!(table.assign(10), Some(1));
		assert_eq!(table.assign(10), Some(1));
		assert_eq!(table.assign(20), Some(2));
		assert_eq!(table.withdraw(&10), Some(1));
		assert_eq!(table.assigned(&10), None);
		assert_eq!(table.addressed(1), Some(&10), "draining keeps the address");
		assert_eq!(table.assign(30), None, "draining index is not reusable");
		assert_eq!(table.release(1), Some((30, 1)), "waiting route takes it");
		assert_eq!(table.assigned(&30), Some(1));
		assert_eq!(table.addressed(1), Some(&30));
	}

	#[test]
	fn withdrawn_while_waiting_is_never_assigned() {
		let mut table = LinkTable::new(1);
		assert_eq!(table.assign(10), Some(1));
		assert_eq!(table.assign(20), None);
		assert_eq!(table.withdraw(&20), None);
		assert_eq!(table.withdraw(&10), Some(1));
		assert_eq!(table.release(1), None);
		assert_eq!(table.release(1), None, "double release is ignored");
		assert_eq!(table.assign(40), Some(1));
	}

	#[test]
	fn readvertised_route_gets_a_fresh_index() {
		let mut table = LinkTable::new(4);
		assert_eq!(table.assign(10), Some(1));
		assert_eq!(table.withdraw(&10), Some(1));
		assert_eq!(table.assign(10), Some(2));
		assert_eq!(table.addressed(1), Some(&10));
		assert_eq!(table.release(1), None);
		assert_eq!(table.addressed(1), None);
		assert_eq!(table.assigned(&10), Some(2));
	}

	#[test]
	fn learned_indexes_are_unique() {
		let mut table = LinkTable::new(4);
		assert!(table.learn(5, 10));
		assert!(!table.learn(5, 20), "index is taken");
		assert!(!table.learn(6, 10), "address already has an index");
		assert!(!table.learn(0, 30), "zero is the link peer");
		assert_eq!(table.via(&10), Some(5));
		assert_eq!(table.learned(5), Some(&10));
		assert_eq!(table.forget(5), Some(10));
		assert_eq!(table.via(&10), None);
		assert!(table.learn(5, 20));
	}
}
