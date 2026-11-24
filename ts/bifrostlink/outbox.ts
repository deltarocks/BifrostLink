export type Flow = string;
export type Lane = { kind: 'control' } | { kind: 'bulk'; flow: Flow };

export const CONTROL: Lane = { kind: 'control' };
export const FLOW_HIGH = 64 << 10;
export const BULK_HIGH = 1 << 20;
export const CONTROL_HIGH = 4 << 20;

export type BulkPush = 'pushed' | 'full' | 'closed';

type FlowQueue = { flow: Flow; queue: Uint8Array[]; bytes: number };

export class Outbox {
	#control: Uint8Array[] = [];
	#controlBytes = 0;
	#overflowed = false;
	onOverflow: (() => void) | null = null;
	#flows: FlowQueue[] = [];
	#bulkBytes = 0;
	#closed = false;
	#ready: (() => void) | null = null;
	#budget = new Set<() => void>();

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
		queue.queue.push(message);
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
		if (this.#closed) {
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
			this.#control.push(message);
		} else {
			this.#pushBulk(lane.flow, message);
		}
		this.#notifyReady();
		return true;
	}

	tryPushBulk(flow: Flow, message: Uint8Array): BulkPush {
		if (this.#closed) {
			return 'closed';
		}
		if (!this.bulkWritable(flow)) {
			return 'full';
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
		this.#notifyReady();
		this.#notifyBudget();
	}

	#pop(): Uint8Array | null | undefined {
		const control = this.#control.shift();
		if (control !== undefined) {
			this.#controlBytes -= control.length;
			return control;
		}
		const flow = this.#flows.shift();
		if (flow !== undefined) {
			const message = flow.queue.shift()!;
			const wasFull = flow.bytes >= FLOW_HIGH || this.#bulkBytes >= BULK_HIGH;
			flow.bytes -= message.length;
			this.#bulkBytes -= message.length;
			const freed = wasFull && flow.bytes < FLOW_HIGH &&
				this.#bulkBytes < BULK_HIGH;
			if (flow.queue.length > 0) {
				this.#flows.push(flow);
			}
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
