import { assert, assertEquals } from '@std/assert';
import {
	type CarrierId,
	defaultSessionConfig,
	type Events,
	type Frame,
	Session,
	type SessionConfig,
} from './session.ts';

class Rng {
	private hi: number;
	private lo: number;

	constructor(seed: number) {
		const x = ((BigInt(seed) * 0x9e3779b97f4a7c15n) & 0xffffffffffffffffn) |
			1n;
		this.hi = Number(x >> 32n);
		this.lo = Number(x & 0xffffffffn);
	}

	private step(): void {
		let hi = this.hi;
		let lo = this.lo;
		let sh = (hi << 13) | (lo >>> 19);
		let sl = lo << 13;
		hi ^= sh;
		lo ^= sl;
		sl = (lo >>> 7) | (hi << 25);
		sh = hi >>> 7;
		hi ^= sh;
		lo ^= sl;
		sh = (hi << 17) | (lo >>> 15);
		sl = lo << 17;
		hi ^= sh;
		lo ^= sl;
		this.hi = hi >>> 0;
		this.lo = lo >>> 0;
	}

	below(n: number): number {
		if (n === 0) {
			return 0;
		}
		this.step();
		return ((this.hi % n) * (0x100000000 % n) + this.lo) % n;
	}

	chance(permille: number): boolean {
		return this.below(1000) < permille;
	}

	bytes(n: number): Uint8Array {
		const out = new Uint8Array(n);
		for (let i = 0; i < n; i++) {
			this.step();
			out[i] = this.lo & 0xff;
		}
		return out;
	}
}

class ByteVec {
	private buf: Uint8Array;
	length: number;

	constructor(init: Uint8Array = new Uint8Array(0)) {
		this.buf = init;
		this.length = init.length;
	}

	push(data: Uint8Array): void {
		if (this.length + data.length > this.buf.length) {
			const grown = new Uint8Array(
				Math.max((this.length + data.length) * 2, 4096),
			);
			grown.set(this.buf.subarray(0, this.length));
			this.buf = grown;
		}
		this.buf.set(data, this.length);
		this.length += data.length;
	}

	view(): Uint8Array {
		return this.buf.subarray(0, this.length);
	}
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
	if (a.length !== b.length) {
		return false;
	}
	for (let i = 0; i < a.length; i++) {
		if (a[i] !== b[i]) {
			return false;
		}
	}
	return true;
}

type Impair = {
	drop: number;
	dup: number;
	reorder: boolean;
	delayMs: number;
	jitterMs: number;
	bytesPerMs: number | null;
	capacity: number;
	paced: boolean;
};

function impair(overrides: Partial<Impair> = {}): Impair {
	return {
		drop: 0,
		dup: 0,
		reorder: false,
		delayMs: 1,
		jitterMs: 0,
		bytesPerMs: null,
		capacity: 256 << 10,
		paced: true,
		...overrides,
	};
}

function frameSize(frame: Frame): number {
	return frame.kind === 'data' ? frame.data.length + 16 : 16;
}

type Queued = { at: number; seq: number; frame: Frame };

class Lane {
	queue: Queued[] = [];
	busyUntil: number | null = null;
	queued = 0;
	seq = 0;
	dropNextData = false;
	waits: [number, number][] = [];
}

class Link {
	up = true;
	lanes: [Lane, Lane] = [new Lane(), new Lane()];

	constructor(
		public id: CarrierId,
		public rank: number,
		public impair: Impair,
	) {}

	push(side: number, frame: Frame, now: number, rng: Rng): void {
		const impair = this.impair;
		const lane = this.lanes[side];
		if (frame.kind === 'data' && lane.dropNextData) {
			lane.dropNextData = false;
			return;
		}
		if (rng.chance(impair.drop)) {
			return;
		}
		const copies = rng.chance(impair.dup) ? 2 : 1;
		const nowUs = now * 1000;
		for (let i = 0; i < copies; i++) {
			const size = frameSize(frame);
			const start = lane.busyUntil === null
				? nowUs
				: Math.max(lane.busyUntil, nowUs);
			const transmit = impair.bytesPerMs === null
				? 0
				: Math.floor(size * 1000 / impair.bytesPerMs);
			if (frame.kind === 'data') {
				lane.waits.push([nowUs, start - nowUs]);
			}
			const busy = start + transmit;
			lane.busyUntil = busy;
			const jitter = rng.below(impair.jitterMs + 1);
			const at = busy + (impair.delayMs + jitter) * 1000;
			lane.queued += size;
			lane.seq += 1;
			lane.queue.push({ at, seq: lane.seq, frame: { ...frame } });
		}
	}

	pop(side: number, now: number, rng: Rng): Frame | null {
		const lane = this.lanes[side];
		const nowUs = now * 1000;
		let pick = -1;
		if (this.impair.reorder) {
			const ready: number[] = [];
			for (let i = 0; i < lane.queue.length; i++) {
				if (lane.queue[i].at <= nowUs) {
					ready.push(i);
				}
			}
			if (ready.length === 0) {
				return null;
			}
			pick = ready[rng.below(ready.length)];
		} else {
			for (let i = 0; i < lane.queue.length; i++) {
				const q = lane.queue[i];
				if (q.at > nowUs) {
					continue;
				}
				if (
					pick < 0 || q.at < lane.queue[pick].at ||
					(q.at === lane.queue[pick].at && q.seq < lane.queue[pick].seq)
				) {
					pick = i;
				}
			}
			if (pick < 0) {
				return null;
			}
		}
		const [{ frame }] = lane.queue.splice(pick, 1);
		lane.queued -= frameSize(frame);
		return frame;
	}
}

class End {
	s: Session;
	out: ByteVec;
	sent = 0;
	chunk = 7 << 10;
	finish = true;
	finished = false;
	closeAfterFinish = false;
	closeOnEof = false;
	read = true;
	readEvery = 1;
	readChunk = Infinity;
	got = new ByteVec();
	eof = false;
	stopped = false;
	seen: Events = { readable: false, writable: false, closed: false };
	private buf = new Uint8Array(5000);

	constructor(cfg: SessionConfig, now: number, out: Uint8Array) {
		this.s = new Session(cfg, now);
		this.out = new ByteVec(out);
	}

	app(step: number, now: number): void {
		while (this.sent < this.out.length && !this.stopped) {
			const end = Math.min(this.sent + this.chunk, this.out.length);
			const w = this.s.write(this.out.view().subarray(this.sent, end));
			if (w.kind === 'wrote') {
				this.sent += w.n;
			} else if (w.kind === 'stopped') {
				this.stopped = true;
			} else {
				break;
			}
		}
		if (
			(this.sent === this.out.length || this.stopped) && this.finish &&
			!this.finished
		) {
			this.finished = true;
			this.s.finish();
			if (this.closeAfterFinish) {
				this.s.close();
			}
		}
		if (this.read && !this.eof && step % this.readEvery === 0) {
			let budget = this.readChunk;
			while (budget > 0) {
				const take = Math.min(budget, this.buf.length);
				const r = this.s.read(this.buf.subarray(0, take), now);
				if (r.kind === 'data') {
					budget -= r.n;
					this.got.push(this.buf.subarray(0, r.n));
				} else if (r.kind === 'eof') {
					this.eof = true;
					if (this.closeOnEof) {
						this.s.close();
					}
					break;
				} else {
					break;
				}
			}
		}
	}
}

const START = 1_000_000;

class Net {
	start = START;
	now = START;
	step = 0;
	rng: Rng;
	maxWindow: number;
	ends: [End, End];
	links: Link[] = [];

	constructor(
		cfg: SessionConfig,
		public seed: number,
		a: Uint8Array,
		b: Uint8Array,
	) {
		this.rng = new Rng(seed);
		this.maxWindow = cfg.maxWindow;
		this.ends = [
			new End({ ...cfg }, this.now, a),
			new End({ ...cfg }, this.now, b),
		];
	}

	addLink(id: CarrierId, rank: number, impair: Impair): void {
		const paced = impair.paced;
		this.links.push(new Link(id, rank, impair));
		for (const end of this.ends) {
			end.s.carrierUp(id, rank, paced);
		}
	}

	link(id: CarrierId): Link {
		const link = this.links.find((l) => l.id === id);
		assert(link, 'link');
		return link;
	}

	down(id: CarrierId): void {
		const link = this.link(id);
		link.up = false;
		link.lanes = [new Lane(), new Lane()];
		for (const end of this.ends) {
			end.s.carrierDown(id, this.now);
		}
	}

	up(id: CarrierId): void {
		const link = this.link(id);
		link.up = true;
		for (const end of this.ends) {
			end.s.carrierUp(id, link.rank, link.impair.paced);
		}
	}

	usable(id: CarrierId, usable: boolean): void {
		for (const end of this.ends) {
			end.s.carrierUsable(id, usable, this.now);
		}
	}

	tick(): void {
		this.step += 1;
		this.now += 1;
		const now = this.now;
		const step = this.step;
		for (const end of this.ends) {
			const t = end.s.pollTimeout();
			if (t !== null && t <= now) {
				end.s.handleTimeout(now);
			}
			end.app(step, now);
		}
		for (let side = 0; side < 2; side++) {
			const writable = (c: CarrierId) =>
				this.links.some((l) =>
					l.id === c && l.up && l.lanes[side].queued < l.impair.capacity
				);
			for (let i = 0; i < 10_000; i++) {
				const sent = this.ends[side].s.pollTransmit(now, writable);
				if (sent === null) {
					break;
				}
				const [carrier, frame] = sent;
				const link = this.link(carrier);
				assert(link.up, 'sent on a carrier that is down');
				link.push(side, frame, now, this.rng);
			}
		}
		for (const link of this.links) {
			for (let side = 0; side < 2; side++) {
				for (
					let frame = link.pop(side, now, this.rng);
					frame !== null;
					frame = link.pop(side, now, this.rng)
				) {
					const receiver = this.ends[1 - side].s;
					if (frame.kind === 'data') {
						assert(
							frame.offset + frame.data.length <=
								receiver['consumed'] + receiver['recvWindow'],
							'flow control limit exceeded',
						);
					}
					receiver.handle(frame, now);
					assert(
						receiver['recvWindow'] <= this.maxWindow,
						'window grew past its cap',
					);
				}
			}
		}
	}

	collectEvents(): void {
		for (const end of this.ends) {
			const events = end.s.takeEvents();
			end.seen.readable ||= events.readable;
			end.seen.writable ||= events.writable;
			end.seen.closed ||= events.closed;
		}
	}

	settled(): boolean {
		return this.ends.every((e) => e.s.isClosed());
	}

	describe(maxSteps: number): string {
		const [a, b] = this.ends.map((e) =>
			`closed=${e.s.isClosed()} failure=${
				JSON.stringify(e.s.failure())
			} sent=${e.sent}/${e.out.length} got=${e.got.length} eof=${e.eof}`
		);
		return `seed ${this.seed}: not settled after ${maxSteps} steps: a ${a}, b ${b}`;
	}

	run(maxSteps: number, events: (net: Net) => void = () => {}): void {
		while (!this.settled()) {
			if (this.step >= maxSteps) {
				assert(false, this.describe(maxSteps));
			}
			events(this);
			this.tick();
			this.collectEvents();
		}
	}

	elapsed(): number {
		return this.now - this.start;
	}

	assertDelivered(): void {
		for (const end of this.ends) {
			assertEquals(end.s.failure(), null);
			assert(end.s.isClosed());
		}
		assert(this.ends[0].eof && this.ends[1].eof, 'both ends read EOF');
		assert(
			sameBytes(this.ends[1].got.view(), this.ends[0].out.view()),
			'a to b is byte-exact',
		);
		assert(
			sameBytes(this.ends[0].got.view(), this.ends[1].out.view()),
			'b to a is byte-exact',
		);
	}
}

function cfg(): SessionConfig {
	return {
		window: 64 << 10,
		maxWindow: 256 << 10,
		maxFrame: 4 << 10,
		rto: 200,
		maxRto: 3000,
		grace: 5000,
		ackDelay: 5,
		pacing: true,
		targetDelay: 25,
		initialCwnd: 16 << 10,
	};
}

function payloads(
	seed: number,
	a: number,
	b: number,
): [Uint8Array, Uint8Array] {
	const rng = new Rng(seed ^ 0xfeed);
	const first = rng.bytes(a);
	return [first, rng.bytes(b)];
}

function envNumber(name: string): number | null {
	const state = Deno.permissions.querySync({ name: 'env', variable: name })
		.state;
	if (state !== 'granted') {
		return null;
	}
	const value = Deno.env.get(name);
	return value !== undefined && /^\d+$/.test(value) ? Number(value) : null;
}

const NONE = new Uint8Array(0);

Deno.test('clean_transfer_retransmits_nothing', () => {
	const [a, b] = payloads(1, 300 << 10, 100 << 10);
	const net = new Net(cfg(), 1, a, b);
	net.addLink(1, 128, impair());
	net.run(100_000);
	net.assertDelivered();
	assertEquals(net.ends[0].s.retransmitted(), 0);
	assertEquals(net.ends[1].s.retransmitted(), 0);
	for (const end of net.ends) {
		assertEquals(end.seen, { readable: true, writable: true, closed: true });
	}
});

Deno.test('survives_each_impairment', () => {
	const cases: [string, Impair][] = [
		['drop', impair({ drop: 30 })],
		['duplicate', impair({ dup: 100 })],
		['reorder', impair({ reorder: true, jitterMs: 20 })],
		['delay', impair({ delayMs: 50 })],
	];
	for (const [, imp] of cases) {
		const [a, b] = payloads(2, 128 << 10, 128 << 10);
		const net = new Net(cfg(), 2, a, b);
		net.addLink(1, 128, imp);
		net.run(1_000_000);
		net.assertDelivered();
	}
});

Deno.test('switches_carriers_mid_transfer', () => {
	const [a, b] = payloads(3, 512 << 10, 256 << 10);
	const net = new Net(cfg(), 3, a, b);
	net.addLink(1, 128, impair({ delayMs: 20 }));
	const fast = impair({ delayMs: 2 });
	net.run(1_000_000, (net) => {
		switch (net.step) {
			case 100:
				net.addLink(2, 10, { ...fast });
				break;
			case 101:
			case 701:
				assert(
					net.ends[0].sent < net.ends[0].out.length || !net.ends[1].eof,
					'event after the transfer',
				);
				break;
			case 300:
				net.usable(2, false);
				break;
			case 400:
				net.usable(2, true);
				break;
			case 500:
				net.down(2);
				break;
			case 700:
				net.up(2);
				break;
		}
	});
	net.assertDelivered();
});

Deno.test('moving_to_a_better_carrier_resends_nothing', () => {
	const [a] = payloads(4, 512 << 10, 0);
	const net = new Net(cfg(), 4, a, NONE);
	net.addLink(1, 128, impair({ delayMs: 20 }));
	net.run(1_000_000, (net) => {
		if (net.step === 100) {
			net.addLink(2, 10, impair({ delayMs: 2 }));
		}
	});
	net.assertDelivered();
	assertEquals(net.ends[0].s.retransmitted(), 0);
});

Deno.test('carrier_failure_mid_transfer', () => {
	const [a, b] = payloads(5, 512 << 10, 512 << 10);
	const net = new Net(cfg(), 5, a, b);
	net.addLink(1, 10, impair({ delayMs: 5, bytesPerMs: 2000 }));
	net.addLink(2, 128, impair({ delayMs: 20 }));
	net.run(1_000_000, (net) => {
		if (net.step === 50) {
			net.down(1);
		}
	});
	net.assertDelivered();
	assert(net.ends[0].s.retransmitted() > 0);
});

Deno.test('slow_reader_is_never_overrun', () => {
	const [a] = payloads(6, 256 << 10, 0);
	const net = new Net(cfg(), 6, a, NONE);
	net.ends[1].readEvery = 97;
	net.addLink(1, 128, impair());
	net.run(1_000_000);
	net.assertDelivered();
});

Deno.test('half_close_in_both_orders', () => {
	for (const [aLen, bLen] of [[16 << 10, 256 << 10], [256 << 10, 16 << 10]]) {
		const [a, b] = payloads(7, aLen, bLen);
		const net = new Net(cfg(), 7, a, b);
		net.addLink(1, 128, impair({ delayMs: 10 }));
		net.run(1_000_000);
		net.assertDelivered();
	}
});

Deno.test('reset_fails_both_ends', () => {
	const [a, b] = payloads(8, 256 << 10, 256 << 10);
	const net = new Net(cfg(), 8, a, b);
	net.addLink(1, 128, impair({ bytesPerMs: 1000 }));
	net.run(100_000, (net) => {
		if (net.step === 20) {
			net.ends[0].s.reset('boom');
		}
	});
	assertEquals(net.ends[0].s.failure(), 'boom');
	assertEquals(net.ends[1].s.failure(), 'boom');
});

Deno.test('write_shutdown_drop_delivers_everything', () => {
	const [a] = payloads(9, 100 << 10, 0);
	const net = new Net(cfg(), 9, a, NONE);
	net.ends[0].closeAfterFinish = true;
	net.ends[1].closeOnEof = true;
	net.addLink(1, 128, impair({ delayMs: 10 }));
	net.run(100_000);
	for (const end of net.ends) {
		assertEquals(end.s.failure(), null);
		assert(end.s.isClosed());
	}
	assert(net.ends[1].eof);
	assert(sameBytes(net.ends[1].got.view(), net.ends[0].out.view()));
});

Deno.test('dropping_the_reader_stops_the_writer', () => {
	const [a] = payloads(10, 1 << 20, 0);
	const net = new Net(cfg(), 10, a, NONE);
	net.ends[1].read = false;
	net.addLink(1, 128, impair({ delayMs: 10 }));
	net.run(100_000, (net) => {
		if (net.step === 10) {
			net.ends[1].s.close();
		}
	});
	for (const end of net.ends) {
		assertEquals(end.s.failure(), null);
		assert(end.s.isClosed());
	}
	assert(net.ends[0].stopped);
	assert(net.ends[0].eof);
	assert(net.ends[0].sent < net.ends[0].out.length);
});

Deno.test('short_outage_is_survived', () => {
	const [a, b] = payloads(11, 256 << 10, 256 << 10);
	const net = new Net(cfg(), 11, a, b);
	net.addLink(1, 128, impair({ delayMs: 10 }));
	net.run(1_000_000, (net) => {
		switch (net.step) {
			case 50:
				net.down(1);
				break;
			case 2050:
				net.up(1);
				break;
		}
	});
	net.assertDelivered();
});

Deno.test('long_outage_fails_after_grace', () => {
	const [a, b] = payloads(12, 256 << 10, 256 << 10);
	const net = new Net(cfg(), 12, a, b);
	net.addLink(1, 128, impair({ bytesPerMs: 1000 }));
	net.run(1_000_000, (net) => {
		if (net.step === 50) {
			net.down(1);
		}
	});
	for (const end of net.ends) {
		assert(end.s.failure()?.includes('no transport'));
	}
	assert(net.elapsed() >= 5000);
	assert(net.elapsed() < 6000);
});

Deno.test('probe_recovers_a_silent_drop', () => {
	const [a] = payloads(13, 256 << 10, 0);
	const net = new Net(cfg(), 13, a, NONE);
	net.addLink(1, 128, impair({ delayMs: 5 }));
	net.run(1_000_000, (net) => {
		if (net.step === 3) {
			net.link(1).lanes[0].dropNextData = true;
		}
	});
	net.assertDelivered();
	const resent = net.ends[0].s.retransmitted();
	assert(resent > 0 && resent <= 256 << 10, `resent ${resent}`);
});

Deno.test('slow_lossless_link_retransmits_nothing', () => {
	const c: SessionConfig = {
		...defaultSessionConfig(),
		window: 1 << 20,
		maxWindow: 1 << 20,
		maxFrame: 64 << 10,
		rto: 1000,
		maxRto: 30000,
		grace: 60000,
		ackDelay: 20,
	};
	const [a] = payloads(14, 512 << 10, 0);
	const net = new Net(c, 14, a, NONE);
	net.addLink(1, 128, impair({ delayMs: 200, bytesPerMs: 100 }));
	net.run(100_000);
	net.assertDelivered();
	assertEquals(net.ends[0].s.retransmitted(), 0);
	assert(net.elapsed() > 5000);
});

function bdpTransfer(maxWindow: number): [Net, number] {
	const c: SessionConfig = {
		...cfg(),
		window: 64 << 10,
		maxWindow,
		maxFrame: 16 << 10,
	};
	const [a] = payloads(15, 4 << 20, 0);
	const net = new Net(c, 15, a, NONE);
	net.addLink(1, 128, impair({ delayMs: 100, capacity: 64 << 20 }));
	net.run(1_000_000);
	net.assertDelivered();
	return [net, net.elapsed()];
}

Deno.test('window_grows_to_fill_a_long_link', () => {
	const [fixed, fixedTime] = bdpTransfer(64 << 10);
	const [grown, grownTime] = bdpTransfer(16 << 20);
	assertEquals(fixed.ends[1].s['recvWindow'], 64 << 10);
	assert(grown.ends[1].s['recvWindow'] > 64 << 10);
	assert(
		grownTime * 3 < fixedTime,
		`grown window took ${grownTime}ms, fixed ${fixedTime}ms`,
	);
});

Deno.test('slow_reader_keeps_the_initial_window', () => {
	const [a] = payloads(16, 512 << 10, 0);
	const net = new Net(cfg(), 16, a, NONE);
	net.ends[1].readChunk = 512;
	net.addLink(1, 128, impair({ delayMs: 20 }));
	net.run(1_000_000);
	net.assertDelivered();
	assertEquals(net.ends[1].s['recvWindow'], 64 << 10);
});

function bloatCfg(pacing: boolean): SessionConfig {
	return {
		...defaultSessionConfig(),
		window: 1 << 20,
		maxWindow: 16 << 20,
		maxFrame: 16 << 10,
		pacing,
	};
}

function bloatLink(paced: boolean): Impair {
	return impair({
		delayMs: 20,
		bytesPerMs: 1000,
		capacity: 8 << 20,
		paced,
	});
}

function bloatRun(pacing: boolean, events: (net: Net) => void = () => {}): Net {
	const [a] = payloads(17, 4 << 20, 0);
	const net = new Net(bloatCfg(pacing), 17, a, NONE);
	net.addLink(1, 128, bloatLink(true));
	net.run(100_000, events);
	net.assertDelivered();
	return net;
}

function worstWaitAfter(net: Net, after: number): number {
	const from = (net.start + after) * 1000;
	let worst = 0;
	for (const [at, wait] of net.link(1).lanes[0].waits) {
		if (at >= from) {
			worst = Math.max(worst, wait);
		}
	}
	return worst / 1000;
}

Deno.test('pacing_keeps_the_queue_short', () => {
	const paced = bloatRun(true);
	const pacedWait = worstWaitAfter(paced, 1000);
	const bloated = bloatRun(false);
	const bloatedWait = worstWaitAfter(bloated, 1000);
	assert(pacedWait < 75, `paced queue waited ${pacedWait}ms`);
	assert(bloatedWait > 500, `unpaced queue only waited ${bloatedWait}ms`);
	const fullRate = Math.floor((4 << 20) / 1000);
	assert(
		paced.elapsed() < 1000 + fullRate * 5 / 4,
		`paced transfer took ${paced.elapsed()}ms`,
	);
});

Deno.test('slow_start_reaches_the_link_rate', () => {
	let atOne = 0;
	let atTwo = 0;
	bloatRun(true, (net) => {
		switch (net.step) {
			case 1000:
				atOne = net.ends[1].got.length;
				break;
			case 2000:
				atTwo = net.ends[1].got.length;
				break;
		}
	});
	assert(
		atTwo - atOne >= 800_000,
		`delivered ${atTwo - atOne} bytes in the second second`,
	);
});

Deno.test('unpaced_carriers_are_not_limited', () => {
	const run = (pacing: boolean) => {
		const [a] = payloads(18, 2 << 20, 0);
		const net = new Net(bloatCfg(pacing), 18, a, NONE);
		net.addLink(1, 128, bloatLink(false));
		net.run(100_000);
		net.assertDelivered();
		return net.elapsed();
	};
	assertEquals(run(true), run(false));
});

Deno.test('bulk_after_small_exchanges_starts_fast', () => {
	const rng = new Rng(19);
	const first = rng.bytes(1 << 20);
	const net = new Net(bloatCfg(true), 19, first, NONE);
	net.ends[0].finish = false;
	net.addLink(1, 128, { ...bloatLink(true), jitterMs: 3 });
	let secondStart = null as number | null;
	let atSecond = 0;
	let afterSecond = null as number | null;
	net.run(100_000, (net) => {
		const step = net.step;
		const firstDone = net.ends[1].got.length >= 1 << 20;
		if (firstDone && secondStart === null) {
			if (step % 20 === 0 && net.ends[0].out.length < (1 << 20) + 100 * 64) {
				const small = net.rng.bytes(64);
				net.ends[0].out.push(small);
			}
			if (
				net.ends[0].out.length >= (1 << 20) + 100 * 64 &&
				net.ends[1].got.length === net.ends[0].out.length
			) {
				const bulk = net.rng.bytes(4 << 20);
				net.ends[0].out.push(bulk);
				net.ends[0].finish = true;
				secondStart = step;
				atSecond = net.ends[1].got.length;
			}
		}
		if (secondStart !== null && step === secondStart + 1000) {
			afterSecond = net.ends[1].got.length - atSecond;
		}
	});
	net.assertDelivered();
	assert(afterSecond !== null, 'second burst ran for a second');
	assert(
		afterSecond >= 800_000,
		`second burst delivered ${afterSecond} bytes in its first second`,
	);
});

Deno.test('fast_link_is_filled', () => {
	const [a] = payloads(20, 32 << 20, 0);
	const c: SessionConfig = { ...defaultSessionConfig(), maxFrame: 16 << 10 };
	const net = new Net(c, 20, a, NONE);
	net.addLink(
		1,
		128,
		impair({
			delayMs: 20,
			bytesPerMs: 20_000,
			capacity: 16 << 20,
		}),
	);
	net.run(100_000);
	net.assertDelivered();
	const fullRate = Math.floor((32 << 20) * 1000 / 20_000) / 1000;
	assert(
		net.elapsed() < 1000 + fullRate * 5 / 4,
		`took ${net.elapsed()}ms, full rate ${fullRate}ms`,
	);
});

Deno.test('randomized', () => {
	const seeds = envNumber('PIPE_SEEDS') ?? 64;
	const first = envNumber('PIPE_FIRST') ?? 0;
	for (let seed = first; seed < seeds; seed++) {
		const rng = new Rng(seed);
		const oneWay = rng.chance(200);
		const [a, b] = payloads(
			seed,
			rng.below(160 << 10),
			oneWay ? 0 : rng.below(160 << 10),
		);
		const window = [16 << 10, 64 << 10, 256 << 10][rng.below(3)];
		const c: SessionConfig = {
			...cfg(),
			window,
			maxWindow: window << rng.below(3),
			maxFrame: Math.min(1 << (10 + rng.below(5)), window),
		};
		const net = new Net(c, seed, a, b);
		if (oneWay) {
			net.ends[0].closeAfterFinish = true;
			net.ends[1].closeOnEof = true;
		}
		net.ends[0].chunk = 1 + rng.below(16 << 10);
		net.ends[1].chunk = 1 + rng.below(16 << 10);
		net.ends[1].readEvery = 1 + rng.below(20);
		const links = 1 + rng.below(2);
		for (let id = 1; id <= links; id++) {
			const imp = impair({
				drop: rng.below(20),
				dup: rng.below(50),
				reorder: rng.chance(300),
				delayMs: rng.below(40),
				jitterMs: rng.below(10),
				paced: rng.chance(500),
			});
			net.addLink(id, id === 1 ? 128 : 10, imp);
		}
		const downUntil: (number | null)[] = new Array(links).fill(null);
		net.run(2_000_000, (net) => {
			const step = net.step;
			for (let id = 1; id <= links; id++) {
				const until = downUntil[id - 1];
				if (until !== null) {
					if (step >= until) {
						downUntil[id - 1] = null;
						net.up(id);
					}
				} else if (net.rng.chance(2)) {
					downUntil[id - 1] = step + 1 + net.rng.below(1500);
					net.down(id);
				} else if (id !== 1) {
					if (net.rng.chance(2)) {
						const usable = net.rng.chance(500);
						net.usable(id, usable);
					}
				}
			}
		});
		if (oneWay) {
			for (const end of net.ends) {
				assertEquals(end.s.failure(), null, `seed ${seed}`);
				assert(end.s.isClosed());
			}
			assert(
				net.ends[1].eof &&
					sameBytes(net.ends[1].got.view(), net.ends[0].out.view()),
				`seed ${seed}`,
			);
		} else {
			net.assertDelivered();
		}
	}
});
