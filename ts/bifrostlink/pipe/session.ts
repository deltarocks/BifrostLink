export type CarrierId = number;

export type Frame =
	| { kind: 'data'; offset: number; fin: boolean; data: Uint8Array }
	| { kind: 'probe'; offset: number }
	| {
		kind: 'ack';
		offset: number;
		limit: number;
		fin: boolean;
		probe: number | null;
		delay: number;
	}
	| { kind: 'stop' }
	| { kind: 'reset'; error: string }
	| { kind: 'blocked'; limit: number };

export type SessionConfig = {
	window: number;
	maxWindow: number;
	maxFrame: number;
	rto: number;
	maxRto: number;
	grace: number;
	ackDelay: number;
	pacing: boolean;
	targetDelay: number;
	initialCwnd: number;
};

export function defaultSessionConfig(): SessionConfig {
	return {
		window: 1 << 20,
		maxWindow: 16 << 20,
		maxFrame: 64 << 10,
		rto: 1000,
		maxRto: 30000,
		grace: 60000,
		ackDelay: 20,
		pacing: true,
		targetDelay: 25,
		initialCwnd: 64 << 10,
	};
}

export type Read =
	| { kind: 'data'; n: number }
	| { kind: 'eof' }
	| { kind: 'blocked' }
	| { kind: 'failed'; error: string };

export type Write =
	| { kind: 'wrote'; n: number }
	| { kind: 'blocked' }
	| { kind: 'stopped' }
	| { kind: 'failed'; error: string };

export type Events = { readable: boolean; writable: boolean; closed: boolean };

type Carrier = {
	id: CarrierId;
	rank: number;
	usable: boolean;
	paced: boolean;
};

const BASE_BUCKET = 60000;

function noEvents(): Events {
	return { readable: false, writable: false, closed: false };
}

function asSecs(ms: number): number {
	return Math.trunc(ms / 1000) + (ms % 1000) / 1000;
}

function truncate(x: number): number {
	return x > 0 ? Math.floor(x) : 0;
}

function formatDuration(ms: number): string {
	return ms >= 1000 ? `${ms / 1000}s` : `${ms}ms`;
}

class Queue<T> {
	private items: (T | undefined)[] = [];
	private head = 0;

	front(): T | undefined {
		return this.items[this.head];
	}

	replaceFront(item: T): void {
		this.items[this.head] = item;
	}

	push(item: T): void {
		this.items.push(item);
	}

	shift(): void {
		this.items[this.head] = undefined;
		this.head++;
		if (this.head >= this.items.length) {
			this.clear();
		} else if (this.head >= 1024 && this.head * 2 >= this.items.length) {
			this.items = this.items.slice(this.head);
			this.head = 0;
		}
	}

	clear(): void {
		this.items = [];
		this.head = 0;
	}

	drain(): T[] {
		const rest = this.items.slice(this.head) as T[];
		this.clear();
		return rest;
	}
}

class SendBuffer {
	private buf = new Uint8Array(0);
	private head = 0;
	private tail = 0;

	get length(): number {
		return this.tail - this.head;
	}

	push(data: Uint8Array): void {
		if (data.length === 0) {
			return;
		}
		if (this.tail + data.length > this.buf.length) {
			const len = this.length;
			const need = len + data.length;
			if (need * 2 <= this.buf.length) {
				this.buf.copyWithin(0, this.head, this.tail);
			} else {
				const grown = new Uint8Array(Math.max(need * 2, 4096));
				grown.set(this.buf.subarray(this.head, this.tail));
				this.buf = grown;
			}
			this.head = 0;
			this.tail = len;
		}
		this.buf.set(data, this.tail);
		this.tail += data.length;
	}

	advance(n: number): void {
		this.head += n;
		if (this.head >= this.tail) {
			this.head = 0;
			this.tail = 0;
		}
	}

	clear(): void {
		this.buf = new Uint8Array(0);
		this.head = 0;
		this.tail = 0;
	}

	copy(start: number, len: number): Uint8Array {
		const from = this.head + start;
		return this.buf.slice(from, from + len);
	}
}

class Reassembly {
	private chunks = new Map<number, Uint8Array>();
	private keys: number[] = [];

	get(offset: number): Uint8Array | undefined {
		return this.chunks.get(offset);
	}

	insert(offset: number, data: Uint8Array): void {
		if (!this.chunks.has(offset)) {
			let lo = 0;
			let hi = this.keys.length;
			while (lo < hi) {
				const mid = (lo + hi) >>> 1;
				if (this.keys[mid] > offset) {
					lo = mid + 1;
				} else {
					hi = mid;
				}
			}
			this.keys.splice(lo, 0, offset);
		}
		this.chunks.set(offset, data);
	}

	first(): number | undefined {
		return this.keys[this.keys.length - 1];
	}

	popFirst(): Uint8Array {
		const offset = this.keys.pop() as number;
		const data = this.chunks.get(offset) as Uint8Array;
		this.chunks.delete(offset);
		return data;
	}
}

type Sent = { end: number; at: number; full: boolean };

class Pacer {
	cwnd: number;
	private slowStart = true;
	private roundEnd = 0;
	private sentQueue = new Queue<Sent>();
	private samples: number[] = [];
	private base: { start: number; min: number }[] = [];

	constructor(cfg: SessionConfig) {
		this.cwnd = cfg.initialCwnd;
	}

	reset(cfg: SessionConfig): void {
		this.cwnd = cfg.initialCwnd;
		this.slowStart = true;
		this.sentQueue.clear();
		this.samples = [];
	}

	resetPath(cfg: SessionConfig): void {
		this.reset(cfg);
		this.base = [];
	}

	sent(
		end: number,
		full: boolean,
		idleFor: number | null,
		now: number,
		cfg: SessionConfig,
	): void {
		const quiet = Math.max(this.baseRtt(), cfg.targetDelay);
		if (idleFor !== null && idleFor > quiet && !this.slowStart) {
			this.slowStart = true;
			this.cwnd = Math.max(this.cwnd, cfg.initialCwnd);
		}
		this.sentQueue.push({ end, at: now, full });
	}

	private baseRtt(): number {
		if (this.base.length === 0) {
			return 0;
		}
		let min = this.base[0].min;
		for (const b of this.base) {
			min = Math.min(min, b.min);
		}
		return min;
	}

	acked(
		acked: number,
		newly: number,
		next: number,
		delay: number,
		now: number,
		cfg: SessionConfig,
	): void {
		let sample: number | null = null;
		for (;;) {
			const front = this.sentQueue.front();
			if (front === undefined || front.end > acked) {
				break;
			}
			this.sentQueue.shift();
			sample = front.full ? Math.max(0, now - front.at - delay) : null;
		}
		if (sample === null) {
			return;
		}
		const rtt = sample;
		this.samples.push(rtt);
		if (this.samples.length > 4) {
			this.samples.shift();
		}
		const last = this.base[this.base.length - 1];
		if (last !== undefined && now < last.start + BASE_BUCKET) {
			last.min = Math.min(last.min, rtt);
		} else {
			this.base.push({ start: now, min: rtt });
			if (this.base.length > 2) {
				this.base.shift();
			}
		}
		const current = Math.min(...this.samples);
		const base = this.baseRtt();
		const queueing = Math.max(0, current - base);
		const target = cfg.targetDelay;
		if (this.slowStart) {
			if (queueing < target / 2) {
				this.cwnd += newly;
			} else {
				this.slowStart = false;
				this.roundEnd = next;
			}
		} else if (queueing <= target) {
			const off = asSecs(target - queueing) / asSecs(target);
			const grow = off * newly * cfg.maxFrame / this.cwnd;
			this.cwnd += truncate(grow);
		} else if (acked >= this.roundEnd) {
			const scale = asSecs(target) / asSecs(queueing);
			this.cwnd = Math.max(
				truncate(this.cwnd * scale),
				Math.floor(this.cwnd / 2),
			);
			this.roundEnd = next;
		}
		const floor = 2 * cfg.maxFrame;
		this.cwnd = Math.min(
			Math.max(this.cwnd, floor),
			Math.max(cfg.maxWindow, floor),
		);
	}
}

export class Session {
	private cfg: SessionConfig;
	private carriers: Carrier[] = [];
	private noCarrierSince: number | null;
	private failed: string | null = null;
	private resetOut: string | null = null;
	private events: Events = noEvents();
	private closed = false;

	private sendBuf = new SendBuffer();
	private acked = 0;
	private next = 0;
	private maxSent = 0;
	private retransmittedBytes = 0;
	private peerLimit: number;
	private blockedAt: number | null = null;
	private writeRefused = false;
	private finQueued = false;
	private finSent = false;
	private finAcked = false;
	private stopped = false;
	private inFlight = new Set<CarrierId>();
	private pacer: Pacer;
	private appDrained: number | null = null;
	private lastDataCarrier: CarrierId | null = null;
	private waitingSince: number | null = null;
	private rto: number;
	private probeWanted = false;
	private probePending: number | null = null;

	private recvNext = 0;
	private recvWindow: number;
	private lastArrival: number | null = null;
	private blockedSeen: { limit: number; seen: number } | null = null;
	private consumed = 0;
	private readBuf = new Queue<Uint8Array>();
	private reassembly = new Reassembly();
	private peerFin: number | null = null;
	private eofRead = false;
	private abandoned = false;
	private stopNeeded = false;
	private stopSent = false;
	private ackNeeded = false;
	private ackDeadline: number | null = null;
	private ackedOffset = 0;
	private ackedLimit: number;
	private finAckSent = false;
	private probeAnswer: number | null = null;

	constructor(cfg: SessionConfig, now: number) {
		this.cfg = { ...cfg };
		this.noCarrierSince = now;
		this.peerLimit = cfg.window;
		this.pacer = new Pacer(cfg);
		this.rto = cfg.rto;
		this.recvWindow = cfg.window;
		this.ackedLimit = cfg.window;
	}

	isClosed(): boolean {
		return this.closed;
	}

	failure(): string | null {
		return this.failed;
	}

	retransmitted(): number {
		return this.retransmittedBytes;
	}

	private written(): number {
		return this.acked + this.sendBuf.length;
	}

	write(data: Uint8Array): Write {
		if (this.failed !== null) {
			return { kind: 'failed', error: this.failed };
		}
		if (this.stopped) {
			return { kind: 'stopped' };
		}
		if (this.finQueued) {
			return { kind: 'failed', error: 'write after finish' };
		}
		const capacity = Math.min(
			Math.max(this.cfg.window, this.peerLimit - this.acked),
			this.cfg.maxWindow,
		);
		const space = Math.max(0, capacity - this.sendBuf.length);
		const n = Math.min(space, data.length);
		if (n === 0 && data.length !== 0) {
			this.writeRefused = true;
			return { kind: 'blocked' };
		}
		this.sendBuf.push(data.subarray(0, n));
		return { kind: 'wrote', n };
	}

	hello(): void {
		this.ackNeeded = true;
	}

	finish(): void {
		if (this.failed === null && !this.stopped) {
			this.finQueued = true;
		}
	}

	abandonRead(): void {
		if (this.abandoned || this.failed !== null) {
			return;
		}
		this.abandoned = true;
		let unread = 0;
		for (const chunk of this.readBuf.drain()) {
			unread += chunk.length;
		}
		this.consumed += unread;
		if (this.peerFin === this.recvNext) {
			this.eofRead = true;
			this.ackNeeded ||= !this.finAckSent;
		} else if (!this.eofRead) {
			this.stopNeeded = true;
		}
		this.checkClosed();
	}

	close(): void {
		this.finish();
		this.abandonRead();
	}

	reset(error: string): void {
		if (this.failed !== null) {
			return;
		}
		this.resetOut = error;
		this.fail(error);
	}

	read(buf: Uint8Array, now: number): Read {
		if (this.failed !== null) {
			return { kind: 'failed', error: this.failed };
		}
		if (this.abandoned) {
			return { kind: 'failed', error: 'reading was abandoned' };
		}
		let n = 0;
		while (n < buf.length) {
			const front = this.readBuf.front();
			if (front === undefined) {
				break;
			}
			const take = Math.min(front.length, buf.length - n);
			buf.set(front.subarray(0, take), n);
			if (take === front.length) {
				this.readBuf.shift();
			} else {
				this.readBuf.replaceFront(front.subarray(take));
			}
			n += take;
		}
		if (n > 0) {
			this.consumed += n;
			this.drained(now);
			if (
				this.consumed + this.recvWindow - this.ackedLimit >=
					Math.floor(this.recvWindow / 4)
			) {
				this.ackNeeded = true;
			}
			return { kind: 'data', n };
		}
		if (this.peerFin === this.recvNext) {
			this.eofRead = true;
			this.checkClosed();
			return { kind: 'eof' };
		}
		return { kind: 'blocked' };
	}

	carrierUp(id: CarrierId, rank: number, paced: boolean): void {
		const c = this.carriers.find((c) => c.id === id);
		if (c !== undefined) {
			c.rank = rank;
			c.usable = true;
			c.paced = paced;
		} else {
			this.carriers.push({ id, rank, usable: true, paced });
		}
		this.noCarrierSince = null;
	}

	private trackGrace(now: number): void {
		if (this.carriers.some((c) => c.usable)) {
			this.noCarrierSince = null;
		} else if (this.noCarrierSince === null) {
			this.noCarrierSince = now;
		}
	}

	carrierUsable(id: CarrierId, usable: boolean, now: number): void {
		const c = this.carriers.find((c) => c.id === id);
		if (c === undefined) {
			return;
		}
		const was = c.usable;
		c.usable = usable;
		if (was && !usable && this.inFlight.has(id)) {
			this.rewind();
		}
		this.trackGrace(now);
	}

	carrierDown(id: CarrierId, now: number): void {
		if (this.carriers.some((c) => c.id === id && c.paced)) {
			this.pacer.resetPath(this.cfg);
		}
		this.carriers = this.carriers.filter((c) => c.id !== id);
		if (this.inFlight.has(id)) {
			this.rewind();
		}
		this.trackGrace(now);
	}

	private usable(id: CarrierId): boolean {
		return this.carriers.some((c) => c.id === id && c.usable);
	}

	private best(writable: (id: CarrierId) => boolean): CarrierId | null {
		let best: Carrier | null = null;
		for (const c of this.carriers) {
			if (!c.usable || !writable(c.id)) {
				continue;
			}
			if (
				best === null || c.rank < best.rank ||
				(c.rank === best.rank && c.id < best.id)
			) {
				best = c;
			}
		}
		return best === null ? null : best.id;
	}

	private rewind(): void {
		this.next = this.acked;
		if (!this.finAcked) {
			this.finSent = false;
		}
		this.inFlight.clear();
		this.probePending = null;
		this.pacer.reset(this.cfg);
	}

	private waiting(): boolean {
		return this.failed === null &&
			!this.stopped &&
			(this.acked < this.written() || (this.finQueued && !this.finAcked));
	}

	private startWaiting(now: number): void {
		if (this.waitingSince === null && this.waiting()) {
			this.waitingSince = now;
		}
	}

	private progress(now: number): void {
		this.rto = this.cfg.rto;
		this.probeWanted = false;
		this.waitingSince = this.waiting() ? now : null;
	}

	private fail(error: string): void {
		this.failed = error;
		this.closed = true;
		this.events = { readable: true, writable: true, closed: true };
	}

	private protocolError(error: string): void {
		this.reset(error);
	}

	private checkClosed(): void {
		if (this.closed) {
			return;
		}
		const sendDone = this.stopped || (this.finQueued && this.finAcked);
		const recvDone = (this.abandoned && (this.stopSent || this.eofRead) &&
			!this.stopNeeded) ||
			(this.eofRead && this.finAckSent);
		const owesAck = this.ackNeeded || this.ackDeadline !== null ||
			this.probeAnswer !== null;
		if (sendDone && recvDone && !owesAck) {
			this.closed = true;
			this.events.closed = true;
		}
	}

	takeEvents(): Events {
		const events = this.events;
		this.events = noEvents();
		return events;
	}

	handle(frame: Frame, now: number): void {
		if (this.failed !== null) {
			return;
		}
		switch (frame.kind) {
			case 'data':
				this.onData(frame.offset, frame.fin, frame.data, now);
				break;
			case 'probe':
				this.probeAnswer = frame.offset;
				break;
			case 'ack':
				this.onAck(
					frame.offset,
					frame.limit,
					frame.fin,
					frame.probe,
					frame.delay / 1000,
					now,
				);
				break;
			case 'stop':
				this.onStop();
				break;
			case 'blocked':
				this.onBlocked(frame.limit, now);
				break;
			case 'reset':
				this.fail(frame.error);
				return;
		}
		this.checkClosed();
	}

	private accept(data: Uint8Array): void {
		this.recvNext += data.length;
		if (this.abandoned) {
			this.consumed += data.length;
		} else if (data.length !== 0) {
			this.readBuf.push(data);
			this.events.readable = true;
		}
	}

	private onData(
		offset: number,
		fin: boolean,
		data: Uint8Array,
		now: number,
	): void {
		const end = offset + data.length;
		if (fin) {
			if (this.peerFin !== null && this.peerFin !== end) {
				this.protocolError('conflicting final size');
				return;
			}
			this.peerFin = end;
			this.ackNeeded = true;
		}
		if (this.peerFin !== null && end > this.peerFin) {
			this.protocolError('data beyond the final size');
			return;
		}
		if (end > this.consumed + this.recvWindow) {
			this.protocolError('data beyond the flow control limit');
			return;
		}
		if (end <= this.recvNext) {
			this.ackNeeded = true;
		} else if (offset > this.recvNext) {
			const held = this.reassembly.get(offset);
			if (held === undefined || held.length < data.length) {
				this.reassembly.insert(offset, data);
			}
			this.ackNeeded = true;
		} else {
			this.lastArrival = now;
			this.accept(data.subarray(this.recvNext - offset));
			let start = this.reassembly.first();
			while (start !== undefined && start <= this.recvNext) {
				const held = this.reassembly.popFirst();
				const heldEnd = start + held.length;
				if (heldEnd > this.recvNext) {
					this.accept(held.subarray(this.recvNext - start));
				}
				start = this.reassembly.first();
			}
			if (
				this.recvNext - this.ackedOffset >= Math.floor(this.recvWindow / 4)
			) {
				this.ackNeeded = true;
			} else if (this.ackDeadline === null) {
				this.ackDeadline = now + this.cfg.ackDelay;
			}
		}
		if (this.peerFin === this.recvNext) {
			this.events.readable = true;
			if (this.abandoned) {
				this.eofRead = true;
				this.stopNeeded = false;
			}
		}
	}

	private onAck(
		offset: number,
		limit: number,
		fin: boolean,
		probe: number | null,
		delay: number,
		now: number,
	): void {
		const written = this.written();
		if (offset > written) {
			this.protocolError('ack beyond the written data');
			return;
		}
		let progressed = false;
		if (offset > this.acked) {
			const newly = offset - this.acked;
			this.sendBuf.advance(newly);
			this.acked = offset;
			this.pacer.acked(offset, newly, this.next, delay, now, this.cfg);
			this.next = Math.max(this.next, offset);
			this.events.writable = true;
			this.writeRefused = false;
			progressed = true;
		}
		if (limit > this.peerLimit) {
			this.peerLimit = limit;
			progressed = true;
		}
		if (fin && this.finQueued && offset === written && !this.finAcked) {
			this.finAcked = true;
			progressed = true;
		}
		if (probe !== null && this.probePending === probe) {
			this.probePending = null;
			if (offset < probe) {
				this.rewind();
			}
		}
		if (this.acked === this.next && (!this.finSent || this.finAcked)) {
			this.inFlight.clear();
		}
		if (progressed) {
			this.progress(now);
		}
	}

	private onBlocked(limit: number, now: number): void {
		if (this.abandoned || this.recvWindow >= this.cfg.maxWindow) {
			return;
		}
		this.blockedSeen = { limit, seen: now };
		this.drained(now);
	}

	private drained(now: number): void {
		const blocked = this.blockedSeen;
		if (blocked === null) {
			return;
		}
		if (this.consumed < blocked.limit) {
			return;
		}
		this.blockedSeen = null;
		if (now <= blocked.seen + this.cfg.ackDelay) {
			this.recvWindow = Math.min(this.recvWindow * 2, this.cfg.maxWindow);
			this.ackNeeded = true;
		}
	}

	private onStop(): void {
		if (this.stopped) {
			return;
		}
		this.stopped = true;
		const written = this.written();
		this.sendBuf.clear();
		this.acked = written;
		this.next = written;
		this.inFlight.clear();
		this.probeWanted = false;
		this.probePending = null;
		this.waitingSince = null;
		this.events.writable = true;
	}

	private makeAck(now: number): Frame {
		const limit = this.consumed + this.recvWindow;
		const fin = this.peerFin === this.recvNext;
		const probe = this.probeAnswer;
		this.probeAnswer = null;
		const frame: Frame = {
			kind: 'ack',
			offset: this.recvNext,
			limit,
			fin,
			probe,
			delay: this.lastArrival === null
				? 0
				: Math.max(0, Math.round((now - this.lastArrival) * 1000)),
		};
		this.ackNeeded = false;
		this.ackDeadline = null;
		this.ackedOffset = this.recvNext;
		this.ackedLimit = limit;
		if (fin) {
			this.finAckSent = true;
		}
		this.checkClosed();
		return frame;
	}

	private noteSent(
		carrier: CarrierId,
		offset: number,
		len: number,
		now: number,
	): void {
		this.inFlight.add(carrier);
		this.lastDataCarrier = carrier;
		if (this.waitingSince === null) {
			this.waitingSince = now;
		}
		const end = offset + len;
		if (len > 0 && offset >= this.maxSent) {
			const idleFor = this.appDrained !== null && offset === this.acked
				? now - this.appDrained
				: null;
			const full = len === this.cfg.maxFrame;
			this.pacer.sent(end, full, idleFor, now, this.cfg);
		}
		if (offset < this.maxSent) {
			this.retransmittedBytes += Math.min(end, this.maxSent) - offset;
		}
		this.maxSent = Math.max(this.maxSent, end);
	}

	pollTransmit(
		now: number,
		writable: (id: CarrierId) => boolean,
	): [CarrierId, Frame] | null {
		this.startWaiting(now);
		const best = this.best(writable);
		if (best === null) {
			return null;
		}
		if (this.resetOut !== null) {
			const error = this.resetOut;
			this.resetOut = null;
			return [best, { kind: 'reset', error }];
		}
		if (this.failed !== null) {
			return null;
		}
		if (this.stopNeeded) {
			this.stopNeeded = false;
			this.stopSent = true;
			this.checkClosed();
			return [best, { kind: 'stop' }];
		}
		if (
			this.ackNeeded ||
			this.probeAnswer !== null ||
			(this.ackDeadline !== null && this.ackDeadline <= now)
		) {
			return [best, this.makeAck(now)];
		}
		if (this.probeWanted) {
			this.probeWanted = false;
			const last = this.lastDataCarrier;
			const carrier = last !== null && this.usable(last) && writable(last)
				? last
				: best;
			this.probePending = this.next;
			return [carrier, { kind: 'probe', offset: this.next }];
		}
		if (this.stopped) {
			return null;
		}
		const written = this.written();
		let limit = Math.min(this.peerLimit, written);
		if (
			this.cfg.pacing && this.carriers.some((c) => c.id === best && c.paced)
		) {
			limit = Math.min(limit, this.acked + this.pacer.cwnd);
		}
		if (this.next < limit) {
			const start = this.next - this.acked;
			const len = Math.min(limit - this.next, this.cfg.maxFrame);
			const data = this.sendBuf.copy(start, len);
			const offset = this.next;
			this.next += len;
			const fin = this.finQueued && this.next === written;
			if (fin) {
				this.finSent = true;
			}
			this.noteSent(best, offset, len, now);
			this.appDrained = this.next === written ? now : null;
			return [best, { kind: 'data', offset, fin, data }];
		}
		if (
			(this.next < written || this.writeRefused) &&
			this.next >= this.peerLimit &&
			this.blockedAt !== this.peerLimit
		) {
			this.blockedAt = this.peerLimit;
			const last = this.lastDataCarrier;
			const carrier = last !== null && this.usable(last) && writable(last)
				? last
				: best;
			return [carrier, { kind: 'blocked', limit: this.peerLimit }];
		}
		if (this.finQueued && !this.finSent && this.next === written) {
			this.finSent = true;
			this.noteSent(best, written, 0, now);
			return [
				best,
				{ kind: 'data', offset: written, fin: true, data: new Uint8Array(0) },
			];
		}
		return null;
	}

	pollTimeout(): number | null {
		if (this.failed !== null) {
			return null;
		}
		const grace = this.noCarrierSince === null
			? null
			: this.noCarrierSince + this.cfg.grace;
		const probe =
			this.waitingSince !== null && this.waiting() && !this.probeWanted
				? this.waitingSince + this.rto
				: null;
		let deadline: number | null = null;
		for (const t of [grace, this.ackDeadline, probe]) {
			if (t !== null && (deadline === null || t < deadline)) {
				deadline = t;
			}
		}
		return deadline;
	}

	handleTimeout(now: number): void {
		if (this.failed !== null) {
			return;
		}
		if (
			this.noCarrierSince !== null &&
			now >= this.noCarrierSince + this.cfg.grace
		) {
			this.fail(`no transport for ${formatDuration(this.cfg.grace)}`);
			return;
		}
		if (this.ackDeadline !== null && this.ackDeadline <= now) {
			this.ackDeadline = null;
			this.ackNeeded = true;
		}
		this.startWaiting(now);
		if (
			this.waitingSince !== null &&
			this.waiting() &&
			!this.probeWanted &&
			now >= this.waitingSince + this.rto
		) {
			this.probeWanted = true;
			this.rto = Math.min(this.rto * 2, this.cfg.maxRto);
			this.waitingSince = now;
		}
	}
}
