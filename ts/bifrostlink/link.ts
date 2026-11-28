export const PEER = 0;
export const CAPACITY = 0xffff;

type Slot<K> = { address: K; draining: boolean };

export class LinkTable<K> {
	#capacity: number;
	#unused = 1;
	#free: number[] = [];
	#mine = new Map<K, number>();
	#slots = new Map<number, Slot<K>>();
	#waiting: K[] = [];
	#theirs = new Map<K, number>();
	#learned = new Map<number, K>();

	constructor(capacity: number = CAPACITY) {
		this.#capacity = Math.min(capacity, CAPACITY);
	}

	#allocate(): number | undefined {
		const free = this.#free.pop();
		if (free !== undefined) {
			return free;
		}
		if (this.#unused > this.#capacity) {
			return undefined;
		}
		return this.#unused++;
	}

	#occupy(index: number, to: K): void {
		this.#mine.set(to, index);
		this.#slots.set(index, { address: to, draining: false });
	}

	assign(to: K): number | undefined {
		const known = this.#mine.get(to);
		if (known !== undefined) {
			return known;
		}
		const index = this.#allocate();
		if (index === undefined) {
			if (!this.#waiting.includes(to)) {
				this.#waiting.push(to);
			}
			return undefined;
		}
		this.#occupy(index, to);
		return index;
	}

	assigned(to: K): number | undefined {
		return this.#mine.get(to);
	}

	withdraw(to: K): number | undefined {
		this.#waiting = this.#waiting.filter((waiting) => waiting !== to);
		const index = this.#mine.get(to);
		if (index === undefined) {
			return undefined;
		}
		this.#mine.delete(to);
		this.#slots.get(index)!.draining = true;
		return index;
	}

	release(index: number): [K, number] | undefined {
		if (this.#slots.get(index)?.draining !== true) {
			return undefined;
		}
		this.#slots.delete(index);
		const to = this.#waiting.shift();
		if (to === undefined) {
			this.#free.push(index);
			return undefined;
		}
		this.#occupy(index, to);
		return [to, index];
	}

	addressed(index: number): K | undefined {
		return this.#slots.get(index)?.address;
	}

	learn(index: number, to: K): boolean {
		if (
			index === PEER || index > CAPACITY || this.#learned.has(index) ||
			this.#theirs.has(to)
		) {
			return false;
		}
		this.#theirs.set(to, index);
		this.#learned.set(index, to);
		return true;
	}

	learned(index: number): K | undefined {
		return this.#learned.get(index);
	}

	forget(index: number): K | undefined {
		const to = this.#learned.get(index);
		if (to === undefined) {
			return undefined;
		}
		this.#learned.delete(index);
		this.#theirs.delete(to);
		return to;
	}

	via(to: K): number | undefined {
		return this.#theirs.get(to);
	}
}
