import { assert, assertEquals } from '@std/assert';
import { type RouteEvent, RouteSet } from './route.ts';

class Net {
	sets = new Map<number, RouteSet<number>>();
	links = new Set<string>();
	queue: Array<[number, RouteEvent<number>]> = [];

	constructor(nodes: Iterable<number>) {
		for (const n of nodes) {
			this.sets.set(n, new RouteSet(n));
		}
	}

	set(n: number): RouteSet<number> {
		return this.sets.get(n)!;
	}

	#key(a: number, b: number): string {
		return `${Math.min(a, b)}-${Math.max(a, b)}`;
	}

	linked(a: number, b: number): boolean {
		return this.links.has(this.#key(a, b));
	}

	link(a: number, b: number, rtt: number) {
		this.links.add(this.#key(a, b));
		this.#push(a, this.set(a).addNeighbor(b, rtt));
		this.#push(b, this.set(b).addNeighbor(a, rtt));
		this.#run();
	}

	unlink(a: number, b: number) {
		this.links.delete(this.#key(a, b));
		this.#push(a, this.set(a).removeNeighbor(b));
		this.#push(b, this.set(b).removeNeighbor(a));
		this.#run();
	}

	#push(from: number, events: RouteEvent<number>[]) {
		for (const e of events) {
			this.queue.push([from, e]);
		}
	}

	#run() {
		let steps = 0;
		while (this.queue.length > 0) {
			const [from, event] = this.queue.shift()!;
			assert(++steps < 100_000, 'routing did not converge');
			switch (event.kind) {
				case 'advertise':
					this.#push(
						event.neighbor,
						this.set(event.neighbor).advertised(
							from,
							event.to,
							event.rtt,
							event.path,
						),
					);
					break;
				case 'update':
					this.#push(
						event.neighbor,
						this.set(event.neighbor).updated(
							from,
							event.to,
							event.rtt,
							event.path,
						),
					);
					break;
				case 'withdraw':
					this.#push(
						event.neighbor,
						this.set(event.neighbor).withdrawn(from, event.to),
					);
					break;
			}
		}
	}

	reaches(at: number, to: number): boolean {
		return this.set(at).has(to);
	}

	connected(at: number, to: number): boolean {
		const seen = new Set([at]);
		const queue = [at];
		while (queue.length > 0) {
			const n = queue.shift()!;
			for (const m of this.sets.keys()) {
				if (this.linked(n, m) && !seen.has(m)) {
					seen.add(m);
					queue.push(m);
				}
			}
		}
		return at !== to && seen.has(to);
	}

	walk(at: number, to: number): number[] {
		const path = [at];
		let current = at;
		while (current !== to) {
			const next = this.set(current).nextHop(to);
			assert(next !== undefined, `${current} has no hop to ${to}: ${path}`);
			assert(
				this.linked(current, next),
				`${current} forwards to non-neighbor ${next}`,
			);
			assert(!path.includes(next), `forwarding loop: ${path} -> ${next}`);
			path.push(next);
			current = next;
		}
		return path;
	}

	check() {
		for (const at of this.sets.keys()) {
			assert(!this.reaches(at, at), `${at} routes to itself`);
			for (const to of this.sets.keys()) {
				if (at === to) {
					continue;
				}
				assertEquals(
					this.reaches(at, to),
					this.connected(at, to),
					`${at} -> ${to}`,
				);
				if (this.reaches(at, to)) {
					this.walk(at, to);
				}
			}
		}
	}
}

function range(a: number, b: number): number[] {
	return Array.from({ length: b - a + 1 }, (_, i) => a + i);
}

Deno.test('told state drives add, update and withdraw', () => {
	const set = new RouteSet(1);
	set.addNeighbor(2, 1);
	set.addNeighbor(3, 1);
	assertEquals(set.advertised(2, 9, 5, [9]), [
		{ kind: 'reachable', to: 9 },
		{ kind: 'advertise', neighbor: 3, to: 9, rtt: 6, path: [2, 9] },
	]);
	assertEquals(set.updated(2, 9, 7, [9]), [
		{ kind: 'update', neighbor: 3, to: 9, rtt: 8, path: [2, 9] },
	]);
	assertEquals(set.updated(2, 9, 7, [9]), []);
	assertEquals(set.withdrawn(2, 9), [
		{ kind: 'unreachable', to: 9 },
		{ kind: 'withdraw', neighbor: 3, to: 9 },
	]);
	assertEquals(set.withdrawn(2, 9), []);
});

Deno.test('dropped link takes the subtree', () => {
	const net = new Net(range(1, 3));
	net.link(1, 2, 0);
	net.link(1, 3, 0);
	net.check();
	net.unlink(1, 3);
	net.check();
	assert(!net.reaches(3, 2));
});

Deno.test('vanished node leaves a cycle', () => {
	const net = new Net(range(1, 4));
	net.link(1, 2, 0);
	net.link(2, 3, 0);
	net.link(3, 1, 0);
	net.link(4, 1, 0);
	net.check();
	net.unlink(4, 1);
	net.check();
});

Deno.test('vanished node leaves a square', () => {
	const net = new Net(range(1, 5));
	net.link(1, 2, 0);
	net.link(2, 3, 0);
	net.link(3, 4, 0);
	net.link(4, 1, 0);
	net.link(5, 1, 0);
	net.check();
	net.unlink(5, 1);
	net.check();
});

Deno.test('routes through a dropped neighbor are forgotten', () => {
	const net = new Net(range(1, 3));
	net.link(1, 2, 0);
	net.link(2, 3, 0);
	net.link(3, 1, 0);
	net.unlink(1, 2);
	net.check();
	assertEquals(net.walk(1, 2), [1, 3, 2]);
	net.unlink(1, 3);
	net.check();
	assert(net.set(1).isEmpty());
});

Deno.test('cost adds up along the path', () => {
	const net = new Net(range(1, 3));
	net.link(1, 2, 10);
	net.link(2, 3, 10);
	assertEquals(net.set(1).rtt(3), 20);
});

Deno.test('cheaper path wins', () => {
	const net = new Net(range(1, 4));
	net.link(1, 2, 1);
	net.link(2, 4, 1);
	net.link(1, 3, 1);
	net.link(3, 4, 50);
	assertEquals(net.walk(1, 4), [1, 2, 4]);
	net.unlink(2, 4);
	net.check();
	assertEquals(net.walk(1, 4), [1, 3, 4]);
	assertEquals(net.set(1).rtt(4), 51);
});

Deno.test('shorter path wins on equal cost', () => {
	const net = new Net(range(1, 5));
	net.link(1, 2, 0);
	net.link(2, 3, 0);
	net.link(3, 4, 0);
	net.link(1, 5, 0);
	net.link(5, 4, 0);
	assertEquals(net.walk(1, 4), [1, 5, 4]);
});

Deno.test('random churn stays consistent', () => {
	const nodes = 6;
	const net = new Net(range(1, nodes));
	let seed = 0x2545f491;
	for (let i = 0; i < 300; i++) {
		seed ^= seed << 13;
		seed >>>= 0;
		seed ^= seed >>> 17;
		seed ^= seed << 5;
		seed >>>= 0;
		const a = seed % nodes + 1;
		const b = Math.floor(seed / nodes) % nodes + 1;
		if (a === b) {
			continue;
		}
		if (net.linked(a, b)) {
			net.unlink(a, b);
		} else {
			net.link(a, b, (seed >>> 20) % 4);
		}
		net.check();
	}
});
