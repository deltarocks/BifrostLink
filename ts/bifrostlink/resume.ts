import { Input, type Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import * as pdsU8 from './generated/u8.ts';
import { type ErrorDecoder, RpcError } from './error.ts';
import type { Stream, StreamOptions } from './stream_cap.ts';

export interface ReconnectWaiter {
	waitReady(
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
	): Promise<void>;
}

export const STATIC_RECONNECT_WAITER: ReconnectWaiter = {
	waitReady(
		_errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		_signal?: AbortSignal,
	): Promise<void> {
		return Promise.reject(
			new RpcError('disconnected', 'stream cannot reconnect'),
		);
	},
};

export function encodeOptCursor<C>(
	cursor: C | undefined,
	output: Output,
	serialize: (value: C, output: Output) => void,
): void {
	if (cursor === undefined) {
		pdsU8.serialize(0, output);
	} else {
		pdsU8.serialize(1, output);
		serialize(cursor, output);
	}
}

export function decodeOptCursor<C>(
	input: Input,
	deserialize: (input: Input) => C,
): C | undefined {
	const tag = pdsU8.deserialize(input);
	if (tag === 0) {
		return undefined;
	}
	if (tag === 1) {
		return deserialize(input);
	}
	throw new PdsError('InvalidValue', `invalid optional cursor tag ${tag}`);
}

export function decodeCursor<C>(
	bytes: Uint8Array,
	deserialize: (input: Input) => C,
): C {
	const input = new Input(bytes);
	const value = deserialize(input);
	if (input.remaining() !== 0) {
		throw new PdsError('InvalidValue', 'trailing bytes in cursor');
	}
	return value;
}

export type ResumableStreamOptions<C> = {
	after?: C;
	window?: number;
	signal?: AbortSignal;
	onResync?: () => void;
};

export class ResumableStream<T, C> implements AsyncIterable<T>, Disposable {
	readonly #waiter: ReconnectWaiter;
	readonly #open: (
		after: C | undefined,
		options: StreamOptions,
	) => Stream<readonly [C, T]>;
	readonly #decodeCursor: (bytes: Uint8Array) => C;
	readonly #errorDecoders: ReadonlyMap<number, ErrorDecoder>;
	readonly #streamOpts: StreamOptions;
	readonly #onResync?: () => void;

	#current: Stream<readonly [C, T]> | null;
	#lastCursor: C | undefined;
	#done = false;
	#started = false;
	#peeked: { has: boolean; value: T | undefined; ended: boolean } = {
		has: false,
		value: undefined,
		ended: false,
	};
	#readyPromise: Promise<void> | null = null;

	private constructor(
		waiter: ReconnectWaiter,
		open: (
			after: C | undefined,
			options: StreamOptions,
		) => Stream<readonly [C, T]>,
		decodeCursorFn: (bytes: Uint8Array) => C,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: ResumableStreamOptions<C>,
	) {
		this.#waiter = waiter;
		this.#open = open;
		this.#decodeCursor = decodeCursorFn;
		this.#errorDecoders = errorDecoders;
		this.#streamOpts = {
			window: options?.window,
			signal: options?.signal,
		};
		this.#onResync = options?.onResync;
		this.#lastCursor = options?.after;
		this.#current = this.#open(this.#lastCursor, this.#streamOpts);
	}

	static __create<T, C>(
		waiter: ReconnectWaiter,
		open: (
			after: C | undefined,
			options: StreamOptions,
		) => Stream<readonly [C, T]>,
		decodeCursorFn: (bytes: Uint8Array) => C,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: ResumableStreamOptions<C>,
	): ResumableStream<T, C> {
		return new ResumableStream<T, C>(
			waiter,
			open,
			decodeCursorFn,
			errorDecoders,
			options,
		);
	}

	get lastCursor(): C | undefined {
		return this.#lastCursor;
	}

	async #step(
		stopOnCheckpoint: boolean,
	): Promise<
		| { kind: 'item'; value: T }
		| { kind: 'checkpoint' }
		| { kind: 'end' }
	> {
		while (true) {
			if (this.#done || this.#streamOpts.signal?.aborted) {
				this.cancel();
				if (this.#streamOpts.signal?.aborted) {
					throw new RpcError('cancelled', 'stream cancelled');
				}
				return { kind: 'end' };
			}
			if (this.#current === null) {
				this.#current = this.#open(this.#lastCursor, this.#streamOpts);
			}
			const ev = await this.#current.__nextEvent();
			switch (ev.kind) {
				case 'item': {
					const [cursor, value] = ev.value;
					this.#lastCursor = cursor;
					return { kind: 'item', value };
				}
				case 'checkpoint': {
					if (ev.cursor.byteLength > 0) {
						try {
							this.#lastCursor = this.#decodeCursor(ev.cursor);
						} catch (e) {
							this.cancel();
							throw new RpcError(
								'decode',
								e instanceof Error ? e.message : String(e),
								{ cause: e },
							);
						}
					}
					if (stopOnCheckpoint) {
						return { kind: 'checkpoint' };
					}
					continue;
				}
				case 'end': {
					this.#done = true;
					this.#current = null;
					return { kind: 'end' };
				}
				case 'disconnected': {
					this.#current = null;
					if (this.#done || this.#streamOpts.signal?.aborted) {
						throw new RpcError('cancelled', 'stream cancelled');
					}
					await this.#waiter.waitReady(
						this.#errorDecoders,
						this.#streamOpts.signal,
					);
					if (this.#done || this.#streamOpts.signal?.aborted) {
						throw new RpcError('cancelled', 'stream cancelled');
					}
					this.#onResync?.();
					this.#current = this.#open(this.#lastCursor, this.#streamOpts);
					continue;
				}
				case 'lagged': {
					this.#current = null;
					if (this.#done || this.#streamOpts.signal?.aborted) {
						throw new RpcError('cancelled', 'stream cancelled');
					}
					this.#onResync?.();
					this.#current = this.#open(this.#lastCursor, this.#streamOpts);
					continue;
				}
				case 'error': {
					this.#done = true;
					this.#current = null;
					throw ev.error;
				}
			}
		}
	}

	ready(): Promise<void> {
		if (this.#readyPromise !== null) {
			return this.#readyPromise;
		}
		this.#readyPromise = (async () => {
			if (this.#peeked.has || this.#peeked.ended) {
				return;
			}
			const step = await this.#step(true);
			if (step.kind === 'item') {
				this.#peeked = { has: true, value: step.value, ended: false };
			} else if (step.kind === 'end') {
				this.#peeked = { has: false, value: undefined, ended: true };
			}
		})();
		return this.#readyPromise;
	}

	async next(): Promise<IteratorResult<T, void>> {
		if (this.#peeked.has) {
			const value = this.#peeked.value as T;
			this.#peeked.has = false;
			this.#peeked.value = undefined;
			return { value, done: false };
		}
		if (this.#peeked.ended) {
			return { value: undefined, done: true };
		}
		const step = await this.#step(false);
		if (step.kind === 'item') {
			return { value: step.value, done: false };
		}
		return { value: undefined, done: true };
	}

	[Symbol.asyncIterator](): AsyncIterableIterator<T> {
		if (this.#started) {
			throw new RpcError(
				'protocol',
				'ResumableStream can only be iterated once',
			);
		}
		this.#started = true;
		return {
			[Symbol.asyncIterator]() {
				return this;
			},
			next: () => this.next(),
			return: (): Promise<IteratorResult<T, void>> => {
				this.cancel();
				return Promise.resolve({ value: undefined, done: true });
			},
		};
	}

	toReadableByteStream(
		this: ResumableStream<Uint8Array, C>,
	): ReadableStream<Uint8Array> {
		const iter = this[Symbol.asyncIterator]();
		return new ReadableStream<Uint8Array>({
			type: 'bytes',
			async pull(controller) {
				try {
					while (true) {
						const step = await iter.next();
						if (step.done) {
							controller.close();
							return;
						}
						if (step.value.byteLength > 0) {
							const chunk: Uint8Array<ArrayBuffer> =
								step.value.buffer instanceof ArrayBuffer
									? (step.value as Uint8Array<ArrayBuffer>)
									: new Uint8Array(step.value);
							controller.enqueue(chunk);
							return;
						}
					}
				} catch (e) {
					controller.error(e);
				}
			},
			cancel() {
				return iter.return?.().then(() => undefined);
			},
		});
	}

	cancel(): void {
		if (this.#done) {
			return;
		}
		this.#done = true;
		if (this.#current !== null) {
			const c = this.#current;
			this.#current = null;
			c.cancel();
		}
	}

	[Symbol.dispose](): void {
		this.cancel();
	}
}

export type WatchStreamOptions = {
	window?: number;
	signal?: AbortSignal;
	onResync?: () => void;
};

export class WatchStream<T> implements AsyncIterable<T>, Disposable {
	readonly #waiter: ReconnectWaiter | null;
	readonly #open: ((options: StreamOptions) => Stream<T>) | null;
	readonly #errorDecoders: ReadonlyMap<number, ErrorDecoder>;
	readonly #streamOpts: StreamOptions;
	readonly #onResync?: () => void;

	#stream: Stream<T> | null;
	#currentValue: T | undefined = undefined;
	#hasCurrent = false;
	#unyieldedCurrent = false;
	#done = false;
	#readyPromise: Promise<T> | null = null;

	private constructor(
		stream: Stream<T>,
		waiter: ReconnectWaiter | null,
		open: ((options: StreamOptions) => Stream<T>) | null,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: WatchStreamOptions,
	) {
		this.#stream = stream;
		this.#waiter = waiter;
		this.#open = open;
		this.#errorDecoders = errorDecoders;
		this.#streamOpts = {
			window: options?.window,
			signal: options?.signal,
		};
		this.#onResync = options?.onResync;
	}

	static __fromStream<T>(stream: Stream<T>): WatchStream<T> {
		return new WatchStream<T>(stream, null, null, new Map(), undefined);
	}

	static __resumable<T>(
		waiter: ReconnectWaiter,
		open: (options: StreamOptions) => Stream<T>,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: WatchStreamOptions,
	): WatchStream<T> {
		const streamOpts: StreamOptions = {
			window: options?.window,
			signal: options?.signal,
		};
		return new WatchStream<T>(
			open(streamOpts),
			waiter,
			open,
			errorDecoders,
			options,
		);
	}

	get current(): T | undefined {
		return this.#currentValue;
	}

	async #pullValue(): Promise<{ done: false; value: T } | { done: true }> {
		while (true) {
			if (this.#done || this.#streamOpts.signal?.aborted) {
				this.cancel();
				if (this.#streamOpts.signal?.aborted) {
					throw new RpcError('cancelled', 'watch stream cancelled');
				}
				return { done: true };
			}
			if (this.#stream === null) {
				if (this.#open === null) {
					this.#done = true;
					return { done: true };
				}
				this.#stream = this.#open(this.#streamOpts);
			}
			const ev = await this.#stream.__nextEvent();
			switch (ev.kind) {
				case 'item': {
					this.#currentValue = ev.value;
					this.#hasCurrent = true;
					return { done: false, value: ev.value };
				}
				case 'checkpoint':
					continue;
				case 'end': {
					this.#done = true;
					this.#stream = null;
					return { done: true };
				}
				case 'disconnected': {
					this.#stream = null;
					if (this.#waiter === null || this.#open === null) {
						this.#done = true;
						throw new RpcError('disconnected', 'peer disconnected');
					}
					await this.#waiter.waitReady(
						this.#errorDecoders,
						this.#streamOpts.signal,
					);
					if (this.#done || this.#streamOpts.signal?.aborted) {
						throw new RpcError('cancelled', 'watch stream cancelled');
					}
					this.#onResync?.();
					this.#stream = this.#open(this.#streamOpts);
					continue;
				}
				case 'lagged': {
					this.#stream = null;
					if (this.#open === null) {
						this.#done = true;
						throw new RpcError('lagged', 'watch stream lagged');
					}
					this.#onResync?.();
					this.#stream = this.#open(this.#streamOpts);
					continue;
				}
				case 'error': {
					this.#done = true;
					this.#stream = null;
					throw ev.error;
				}
			}
		}
	}

	ready(): Promise<T> {
		if (this.#hasCurrent) {
			return Promise.resolve(this.#currentValue as T);
		}
		if (this.#readyPromise !== null) {
			return this.#readyPromise;
		}
		this.#readyPromise = (async () => {
			const res = await this.#pullValue();
			if (res.done) {
				throw new RpcError('protocol', 'watch stream ended before first value');
			}
			this.#unyieldedCurrent = true;
			return res.value;
		})();
		return this.#readyPromise;
	}

	async changed(): Promise<T> {
		const res = await this.#pullValue();
		if (res.done) {
			throw new RpcError('cancelled', 'watch stream ended');
		}
		this.#unyieldedCurrent = false;
		return res.value;
	}

	async drive(
		onValue: (value: T) => void | Promise<void>,
	): Promise<void> {
		for await (const value of this) {
			await onValue(value);
		}
	}

	[Symbol.asyncIterator](): AsyncIterableIterator<T> {
		return {
			[Symbol.asyncIterator]() {
				return this;
			},
			next: async (): Promise<IteratorResult<T, void>> => {
				if (this.#unyieldedCurrent) {
					this.#unyieldedCurrent = false;
					return { value: this.#currentValue as T, done: false };
				}
				const res = await this.#pullValue();
				if (res.done) {
					return { value: undefined, done: true };
				}
				return { value: res.value, done: false };
			},
			return: (): Promise<IteratorResult<T, void>> => {
				this.cancel();
				return Promise.resolve({ value: undefined, done: true });
			},
		};
	}

	cancel(): void {
		if (this.#done) {
			return;
		}
		this.#done = true;
		if (this.#stream !== null) {
			const s = this.#stream;
			this.#stream = null;
			s.cancel();
		}
	}

	[Symbol.dispose](): void {
		this.cancel();
	}
}
