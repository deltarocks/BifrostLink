import type { Key } from './key.ts';
import { CAPACITY, LinkTable, PEER } from './link.ts';
import * as packet from './packet.ts';

export type Flow = string;
export type Lane = { kind: 'control' } | { kind: 'bulk'; flow: Flow };

export const CONTROL: Lane = { kind: 'control' };
export const FLOW_HIGH = 64 << 10;
export const BULK_HIGH = 1 << 20;
export const CONTROL_HIGH = 4 << 20;

export type BulkPush = 'pushed' | 'full' | 'closed' | 'unroutable';

export type Addressing =
	| { kind: 'link' }
	| { kind: 'local'; to: Key }
	| { kind: 'transit'; sender: Key; receiver: Key };

export const LINK: Addressing = { kind: 'link' };

export type Withdrawn = { index: number; flushed: Promise<boolean> };

type Queued = { sequence: number; message: Uint8Array };
type FlowQueue = { flow: Flow; queue: Queued[]; bytes: number };
type Barrier = { at: number; pass: (passed: boolean) => void };

export class Outbox {
	#peer: Key;
	#table: LinkTable<Key>;
	#pushed = 0;
	#barriers: Barrier[] = [];
	#control: Queued[] = [];
	#controlBytes = 0;
	#overflowed = false;
	onOverflow: (() => void) | null = null;
	#flows: FlowQueue[] = [];
	#bulkBytes = 0;
	#closed = false;
	#ready: (() => void) | null = null;
	#budget = new Set<() => void>();

	constructor(peer: Key = '', capacity: number = CAPACITY) {
		this.#peer = peer;
		this.#table = new LinkTable(capacity);
	}

	#flowBytes(flow: Flow): number {
		return this.#flows.find((f) => f.flow === flow)?.bytes ?? 0;
	}

	#pushBulk(flow: Flow, message: Uint8Array) {
		this.#bulkBytes += message.length;
		let queue = this.#flows.find((f) => f.flow === flow);
		if (queue === undefined) {
			queue = { flow, queue: [], bytes: 0 };
			this.#flows.push(queue);
		}
		queue.bytes += message.length;
		queue.queue.push({ sequence: this.#pushed++, message });
	}

	#oldest(): number {
		let oldest = this.#control[0]?.sequence ?? Infinity;
		for (const flow of this.#flows) {
			oldest = Math.min(oldest, flow.queue[0].sequence);
		}
		return oldest;
	}

	#barrier(): Promise<boolean> {
		const at = this.#pushed;
		if (this.#closed) {
			return Promise.resolve(false);
		}
		if (this.#oldest() >= at) {
			return Promise.resolve(true);
		}
		return new Promise((pass) => this.#barriers.push({ at, pass }));
	}

	#passBarriers(): void {
		if (this.#barriers.length === 0) {
			return;
		}
		const oldest = this.#oldest();
		const waiting: Barrier[] = [];
		for (const barrier of this.#barriers) {
			if (barrier.at <= oldest) {
				barrier.pass(true);
			} else {
				waiting.push(barrier);
			}
		}
		this.#barriers = waiting;
	}

	#via(to: Key): number | undefined {
		return to === this.#peer ? PEER : this.#table.via(to);
	}

	#stamp(message: Uint8Array, addressing: Addressing): boolean {
		if (addressing.kind === 'link') {
			return true;
		}
		const sender = addressing.kind === 'local'
			? PEER
			: this.#table.assigned(addressing.sender);
		const receiver = this.#via(
			addressing.kind === 'local' ? addressing.to : addressing.receiver,
		);
		if (sender === undefined || receiver === undefined) {
			return false;
		}
		const slots = packet.slots(message);
		if (slots === null) {
			return false;
		}
		packet.stamp(message, slots, sender, receiver);
		return true;
	}

	assign(to: Key): number | undefined {
		return this.#table.assign(to);
	}

	assigned(to: Key): number | undefined {
		return this.#table.assigned(to);
	}

	withdraw(to: Key): Withdrawn | undefined {
		const index = this.#table.withdraw(to);
		return index === undefined
			? undefined
			: { index, flushed: this.#barrier() };
	}

	release(index: number): [Key, number] | undefined {
		return this.#table.release(index);
	}

	addressed(index: number): Key | undefined {
		return this.#table.addressed(index);
	}

	learn(index: number, to: Key): boolean {
		return this.#table.learn(index, to);
	}

	learned(index: number): Key | undefined {
		return this.#table.learned(index);
	}

	forget(index: number): { to: Key | undefined; flushed: Promise<boolean> } {
		return { to: this.#table.forget(index), flushed: this.#barrier() };
	}

	#notifyReady() {
		const ready = this.#ready;
		this.#ready = null;
		ready?.();
	}

	#notifyBudget() {
		const waiters = [...this.#budget];
		this.#budget.clear();
		for (const waiter of waiters) {
			waiter();
		}
	}

	push(message: Uint8Array, lane: Lane): boolean {
		return this.route(message, LINK, lane);
	}

	route(message: Uint8Array, addressing: Addressing, lane: Lane): boolean {
		if (this.#closed || !this.#stamp(message, addressing)) {
			return false;
		}
		if (lane.kind === 'control') {
			if (
				this.#controlBytes > 0 &&
				this.#controlBytes + message.length > CONTROL_HIGH
			) {
				this.#overflowed = true;
				this.close();
				this.onOverflow?.();
				return false;
			}
			this.#controlBytes += message.length;
			this.#control.push({ sequence: this.#pushed++, message });
		} else {
			this.#pushBulk(lane.flow, message);
		}
		this.#notifyReady();
		return true;
	}

	tryPushBulk(flow: Flow, message: Uint8Array): BulkPush {
		return this.tryRouteBulk(flow, message, LINK);
	}

	tryRouteBulk(
		flow: Flow,
		message: Uint8Array,
		addressing: Addressing,
	): BulkPush {
		if (this.#closed) {
			return 'closed';
		}
		if (!this.bulkWritable(flow)) {
			return 'full';
		}
		if (!this.#stamp(message, addressing)) {
			return 'unroutable';
		}
		this.#pushBulk(flow, message);
		this.#notifyReady();
		return 'pushed';
	}

	bulkWritable(flow: Flow): boolean {
		return !this.#closed && this.#bulkBytes < BULK_HIGH &&
			this.#flowBytes(flow) < FLOW_HIGH;
	}

	onBudget(flow: Flow, waiter: () => void): () => void {
		if (this.bulkWritable(flow) || this.#closed) {
			queueMicrotask(waiter);
			return () => {};
		}
		this.#budget.add(waiter);
		return () => this.#budget.delete(waiter);
	}

	get bulkBytes(): number {
		return this.#bulkBytes;
	}

	get closed(): boolean {
		return this.#closed;
	}

	get overflowed(): boolean {
		return this.#overflowed;
	}

	close() {
		this.#closed = true;
		this.#control = [];
		this.#controlBytes = 0;
		this.#flows = [];
		this.#bulkBytes = 0;
		const barriers = this.#barriers;
		this.#barriers = [];
		for (const barrier of barriers) {
			barrier.pass(false);
		}
		this.#notifyReady();
		this.#notifyBudget();
	}

	#pop(): Uint8Array | null | undefined {
		const control = this.#control.shift()?.message;
		if (control !== undefined) {
			this.#controlBytes -= control.length;
			this.#passBarriers();
			return control;
		}
		const flow = this.#flows.shift();
		if (flow !== undefined) {
			const message = flow.queue.shift()!.message;
			const wasFull = flow.bytes >= FLOW_HIGH || this.#bulkBytes >= BULK_HIGH;
			flow.bytes -= message.length;
			this.#bulkBytes -= message.length;
			const freed = wasFull && flow.bytes < FLOW_HIGH &&
				this.#bulkBytes < BULK_HIGH;
			if (flow.queue.length > 0) {
				this.#flows.push(flow);
			}
			this.#passBarriers();
			if (freed) {
				this.#notifyBudget();
			}
			return message;
		}
		return this.#closed ? null : undefined;
	}

	async next(): Promise<Uint8Array | null> {
		while (true) {
			const next = this.#pop();
			if (next !== undefined) {
				return next;
			}
			await new Promise<void>((resolve) => this.#ready = resolve);
		}
	}
}
