import { RpcError } from './error.ts';
import { AsyncQueue } from './stream.ts';

export const DEFAULT_STREAM_WINDOW = 32;

export type StreamOptions = {
	signal?: AbortSignal;
	window?: number;
};

export type OutputStreamEvent =
	| { kind: 'item'; body: Uint8Array }
	| { kind: 'value'; value: unknown }
	| { kind: 'end' }
	| { kind: 'error'; error: Error };

export class OutputStream<T> implements AsyncIterable<T>, AsyncIterator<T> {
	readonly #queue: AsyncQueue<OutputStreamEvent>;
	readonly #decode: (body: Uint8Array) => T;
	readonly #window: number;
	readonly #grant: (credits: number) => void;
	readonly #onCancel: () => void;
	#consumed = 0;
	#done = false;
	#defused = false;

	constructor(
		queue: AsyncQueue<OutputStreamEvent>,
		decode: (body: Uint8Array) => T,
		window: number,
		grant: (credits: number) => void,
		onCancel: () => void,
	) {
		this.#queue = queue;
		this.#decode = decode;
		this.#window = Math.max(1, window);
		this.#grant = grant;
		this.#onCancel = onCancel;
	}

	static failed<T>(error: Error): OutputStream<T> {
		const queue = new AsyncQueue<OutputStreamEvent>();
		queue.push({ kind: 'error', error });
		queue.close();
		return new OutputStream<T>(
			queue,
			() => {
				throw error;
			},
			1,
			() => {},
			() => {},
		);
	}

	[Symbol.asyncIterator](): OutputStream<T> {
		return this;
	}

	async next(): Promise<IteratorResult<T, void>> {
		if (this.#done) {
			return { value: undefined, done: true };
		}
		const ev = await this.#queue.next();
		if (ev === null) {
			this.#done = true;
			this.#defused = true;
			throw new RpcError('disconnected', 'peer disconnected');
		}
		if (ev.kind === 'end') {
			this.#done = true;
			this.#defused = true;
			return { value: undefined, done: true };
		}
		if (ev.kind === 'error') {
			this.#done = true;
			this.#defused = true;
			throw ev.error;
		}
		let value: T;
		if (ev.kind === 'value') {
			value = ev.value as T;
		} else {
			try {
				value = this.#decode(ev.body);
			} catch (e) {
				this.cancel();
				throw new RpcError(
					'decode',
					e instanceof Error ? e.message : String(e),
					{ cause: e },
				);
			}
		}
		this.#consumed++;
		const threshold = Math.max(1, Math.floor(this.#window / 2));
		if (this.#consumed >= threshold) {
			const n = this.#consumed;
			this.#consumed = 0;
			this.#grant(n);
		}
		return { value, done: false };
	}

	return(): Promise<IteratorResult<T, void>> {
		this.cancel();
		return Promise.resolve({ value: undefined, done: true });
	}

	cancel(): void {
		if (this.#done) {
			return;
		}
		this.#done = true;
		if (!this.#defused) {
			this.#defused = true;
			this.#onCancel();
		}
		this.#queue.close();
	}

	[Symbol.dispose](): void {
		this.cancel();
	}
}
