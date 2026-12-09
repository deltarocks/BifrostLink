use std::time::Duration;

use rand::RngExt as _;
use rand::seq::IndexedRandom as _;

use super::{Profile, World, seeds};
use crate::link::CAPACITY;
use crate::testing::{UNEXPORTED, UNROUTED};

const NETWORK: Profile = Profile {
	max: Duration::from_micros(300),
	stall: 0.03,
	stall_max: Duration::from_millis(10),
};

const LEAF: Profile = Profile {
	max: Duration::from_micros(50),
	stall: 0.0,
	stall_max: Duration::ZERO,
};

const CORE: Profile = Profile {
	max: Duration::from_millis(1),
	stall: 0.05,
	stall_max: Duration::from_millis(20),
};

fn traffic(world: &mut World, nodes: &[u32]) {
	let from = *nodes.choose(&mut world.rng).expect("nodes");
	let to = *nodes.choose(&mut world.rng).expect("nodes");
	if from == to {
		return;
	}
	match world.rng.random_range(0..10) {
		0..4 => world.request(from, to),
		4..6 => world.notify(from, to),
		_ => {
			for _ in 0..world.rng.random_range(1..=8) {
				world.datagram(from, to);
			}
		}
	}
}

async fn network(seed: u64) {
	let mut world = World::new("network", seed);
	let size = world.rng.random_range(4..=7u32);
	let capacities: &[u16] = if world.rng.random_bool(0.5) {
		&[1, 2, 3, CAPACITY]
	} else {
		&[CAPACITY]
	};
	let nodes: Vec<u32> = (1..=size).collect();
	for node in &nodes {
		world.add_node(*node);
	}
	for node in 2..=size {
		let peer = world.rng.random_range(1..node);
		let capacity = *capacities.choose(&mut world.rng).expect("capacities");
		world.link(node, peer, NETWORK, capacity);
	}
	for _ in 0..300 {
		match world.rng.random_range(0..100) {
			0..70 => traffic(&mut world, &nodes),
			70..80 => {
				let a = *nodes.choose(&mut world.rng).expect("nodes");
				let b = *nodes.choose(&mut world.rng).expect("nodes");
				let capacity = *capacities.choose(&mut world.rng).expect("capacities");
				world.link(a, b, NETWORK, capacity);
			}
			roll => {
				let Some((a, b)) = world.edge_list().choose(&mut world.rng).copied() else {
					continue;
				};
				match roll {
					80..88 => world.unlink(a, b),
					88..92 => world.drop_side(a, b),
					92..96 => world.reconnect(a, b),
					_ => world.relink(a, b),
				}
			}
		}
		world.pause(Duration::from_millis(2)).await;
	}
	world.check().await;
}

async fn single_link(seed: u64) {
	const LEFT: u32 = 1;
	const RIGHT: u32 = 2;
	let mut world = World::new("single link", seed);
	let leaves = [
		(11, LEFT),
		(12, LEFT),
		(13, LEFT),
		(21, RIGHT),
		(22, RIGHT),
		(23, RIGHT),
	];
	for node in [LEFT, RIGHT]
		.into_iter()
		.chain(leaves.iter().map(|(leaf, _)| *leaf))
	{
		world.add_node(node);
	}
	let core = world.rng.random_range(1..=3);
	world.link(LEFT, RIGHT, CORE, core);
	for (leaf, hub) in leaves {
		if world.rng.random_bool(0.5) {
			world.link(leaf, hub, LEAF, CAPACITY);
		}
	}
	let nodes = world.node_ids();
	for _ in 0..400 {
		match world.rng.random_range(0..100) {
			0..15 => {
				let (leaf, hub) = *leaves.choose(&mut world.rng).expect("leaves");
				if !world.linked(leaf, hub) {
					world.link(leaf, hub, LEAF, CAPACITY);
				} else if world.rng.random_bool(0.7) {
					world.unlink(leaf, hub);
				} else {
					world.drop_side(hub, leaf);
				}
			}
			15..17 => world.relink(LEFT, RIGHT),
			_ => traffic(&mut world, &nodes),
		}
		world.pause(Duration::from_millis(1)).await;
	}
	world.check().await;
}

async fn filtered(seed: u64) {
	let mut world = World::new("filtered", seed);
	let size = world.rng.random_range(4..=6u32);
	let capacities: &[u16] = if world.rng.random_bool(0.5) {
		&[1, 2, CAPACITY]
	} else {
		&[CAPACITY]
	};
	let mut nodes: Vec<u32> = (1..=size).collect();
	for special in [UNROUTED, UNEXPORTED] {
		if world.rng.random_bool(0.5) {
			nodes.push(special);
		}
	}
	for node in &nodes {
		world.add_node(*node);
	}
	for i in 1..nodes.len() {
		let peer = nodes[world.rng.random_range(0..i)];
		let capacity = *capacities.choose(&mut world.rng).expect("capacities");
		world.link(nodes[i], peer, NETWORK, capacity);
	}
	for _ in 0..300 {
		match world.rng.random_range(0..100) {
			0..50 => traffic(&mut world, &nodes),
			50..80 => {
				let Some((a, b)) = world.edge_list().choose(&mut world.rng).copied() else {
					continue;
				};
				let (at, neighbor) = if world.rng.random_bool(0.5) {
					(a, b)
				} else {
					(b, a)
				};
				let others: Vec<u32> = nodes
					.iter()
					.copied()
					.filter(|to| *to != at && *to != neighbor)
					.collect();
				let to = *others.choose(&mut world.rng).expect("others");
				world.toggle_export(at, neighbor, to);
			}
			80..88 => {
				let a = *nodes.choose(&mut world.rng).expect("nodes");
				let b = *nodes.choose(&mut world.rng).expect("nodes");
				let capacity = *capacities.choose(&mut world.rng).expect("capacities");
				world.link(a, b, NETWORK, capacity);
			}
			roll => {
				let Some((a, b)) = world.edge_list().choose(&mut world.rng).copied() else {
					continue;
				};
				match roll {
					88..94 => world.unlink(a, b),
					94..97 => world.reconnect(a, b),
					_ => world.relink(a, b),
				}
			}
		}
		world.pause(Duration::from_millis(2)).await;
	}
	if world.rng.random_bool(0.5) {
		world.export_all();
	}
	world.check().await;
}

#[tokio::test(start_paused = true)]
async fn export_filter_churn_stays_consistent() {
	for seed in seeds(4) {
		filtered(seed).await;
	}
}

#[tokio::test(start_paused = true)]
async fn network_survives_churn() {
	for seed in seeds(4) {
		network(seed).await;
	}
}

#[tokio::test(start_paused = true)]
async fn single_link_reuses_indexes_safely() {
	for seed in seeds(4) {
		single_link(seed).await;
	}
}
