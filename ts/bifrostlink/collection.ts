import { type ErrorDecoder, RpcError } from './error.ts';
import * as WireCollectionFrame from './generated/CollectionFrame.ts';
import type { DecodeInput, EncodeOutput } from './resource.ts';
import type { ReconnectWaiter } from './resume.ts';
import {
	DEFAULT_COMPACT_MAX,
	type PushResult,
	Stream,
	type StreamCleanup,
	type StreamOptions,
	type StreamSink,
} from './stream_cap.ts';

export const COLLECTION_RESET_CHUNK_SIZE = 256;

export type CollectionFrame<K, V> =
	| { kind: 'snapshot'; entries: Array<readonly [K, V]> }
	| { kind: 'reset_start' }
	| { kind: 'reset_chunk'; entries: Array<readonly [K, V]> }
	| { kind: 'reset_commit' }
	| { kind: 'upsert'; key: K; value: V }
	| { kind: 'remove'; key: K };

export type CollectionOp<K, V> =
	| { kind: 'upsert'; key: K; value: V }
	| { kind: 'remove'; key: K };

export type CollectionUpdate<K, V> =
	| { kind: 'reset'; entries: Array<readonly [K, V]> }
	| { kind: 'patch'; ops: Array<CollectionOp<K, V>> };

export interface CollectionBackend<K, V> {
	reset(entries: Array<readonly [K, V]>): void;
	patch(ops: Array<CollectionOp<K, V>>): void;
}

export function mapBackend<K, V>(map: Map<K, V>): CollectionBackend<K, V> {
	return {
		reset(entries) {
			map.clear();
			for (const [k, v] of entries) {
				map.set(k, v);
			}
		},
		patch(ops) {
			for (const op of ops) {
				if (op.kind === 'upsert') {
					map.set(op.key, op.value);
				} else {
					map.delete(op.key);
				}
			}
		},
	};
}

export type CollectionSinkSetup<K, V> = (
	sink: CollectionSink<K, V>,
	signal: AbortSignal,
) => void | StreamCleanup | Promise<void | StreamCleanup>;

export class CollectionSink<K, V> {
	readonly #sink: StreamSink<CollectionFrame<K, V>>;

	private constructor(sink: StreamSink<CollectionFrame<K, V>>) {
		this.#sink = sink;
	}

	static channel<K, V>(
		options?: { maxKeys?: number },
	): [Stream<CollectionFrame<K, V>>, CollectionSink<K, V>] {
		const max = options?.maxKeys ?? DEFAULT_COMPACT_MAX;
		const [stream, sink] = Stream.channel<CollectionFrame<K, V>>({
			overflow: { kind: 'compact', max, collection: true },
		});
		return [stream, new CollectionSink<K, V>(sink)];
	}

	/**
	 * Create a collection stream from a callback setup function.
	 *
	 * The optional cleanup function returned by `setup` runs at most once when
	 * the stream closes or `options.signal` aborts.
	 */
	static from<K, V>(
		setup: CollectionSinkSetup<K, V>,
		options?: { maxKeys?: number; signal?: AbortSignal },
	): Stream<CollectionFrame<K, V>> {
		const max = options?.maxKeys ?? DEFAULT_COMPACT_MAX;
		return Stream.fromSink<CollectionFrame<K, V>>(
			(rawSink, signal) => setup(new CollectionSink<K, V>(rawSink), signal),
			{
				overflow: { kind: 'compact', max, collection: true },
				signal: options?.signal,
			},
		);
	}

	sendSnapshot(
		entries: Array<readonly [K, V]>,
		chunkSize: number = COLLECTION_RESET_CHUNK_SIZE,
	): PushResult {
		const limit = Math.max(1, chunkSize);
		if (entries.length <= limit) {
			return this.#sink.push({ kind: 'snapshot', entries });
		}
		const r0 = this.#sink.push({ kind: 'reset_start' });
		if (r0 !== 'ok') return r0;
		for (let i = 0; i < entries.length; i += limit) {
			const chunk = entries.slice(i, i + limit);
			const rc = this.#sink.push({ kind: 'reset_chunk', entries: chunk });
			if (rc !== 'ok') return rc;
		}
		return this.#sink.push({ kind: 'reset_commit' });
	}

	upsert(key: K, value: V): PushResult {
		return this.#sink.push({ kind: 'upsert', key, value });
	}

	remove(key: K): PushResult {
		return this.#sink.push({ kind: 'remove', key });
	}

	ready(): boolean {
		return this.#sink.ready();
	}

	end(): void {
		this.#sink.end();
	}

	fail(error: unknown): void {
		this.#sink.fail(error);
	}

	get signal(): AbortSignal {
		return this.#sink.signal;
	}

	get closed(): Promise<void> {
		return this.#sink.closed;
	}

	get isClosed(): boolean {
		return this.#sink.isClosed;
	}
}

export type CollectionStreamOptions = {
	window?: number;
	signal?: AbortSignal;
	onResync?: () => void;
};

export class CollectionStream<K, V>
	implements AsyncIterable<CollectionUpdate<K, V>>, Disposable {
	readonly #waiter: ReconnectWaiter | null;
	readonly #open:
		| ((options: StreamOptions) => Stream<CollectionFrame<K, V>>)
		| null;
	readonly #errorDecoders: ReadonlyMap<number, ErrorDecoder>;
	readonly #streamOpts: StreamOptions;
	readonly #onResync?: () => void;

	#stream: Stream<CollectionFrame<K, V>> | null;
	#resetBuf: Array<readonly [K, V]> | null = null;
	#peeked: CollectionUpdate<K, V> | null = null;
	#readyPromise: Promise<Array<readonly [K, V]>> | null = null;
	#done = false;
	#started = false;

	private constructor(
		stream: Stream<CollectionFrame<K, V>>,
		waiter: ReconnectWaiter | null,
		open:
			| ((options: StreamOptions) => Stream<CollectionFrame<K, V>>)
			| null,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: CollectionStreamOptions,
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

	static __fromStream<K, V>(
		stream: Stream<CollectionFrame<K, V>>,
	): CollectionStream<K, V> {
		return new CollectionStream<K, V>(
			stream,
			null,
			null,
			new Map(),
			undefined,
		);
	}

	static __resumable<K, V>(
		waiter: ReconnectWaiter,
		open: (options: StreamOptions) => Stream<CollectionFrame<K, V>>,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: CollectionStreamOptions,
	): CollectionStream<K, V> {
		const streamOpts: StreamOptions = {
			window: options?.window,
			signal: options?.signal,
		};
		return new CollectionStream<K, V>(
			open(streamOpts),
			waiter,
			open,
			errorDecoders,
			options,
		);
	}

	async #nextUpdate(): Promise<CollectionUpdate<K, V> | null> {
		while (true) {
			if (this.#done || this.#streamOpts.signal?.aborted) {
				this.cancel();
				if (this.#streamOpts.signal?.aborted) {
					throw new RpcError('cancelled', 'collection stream cancelled');
				}
				return null;
			}
			if (this.#stream === null) {
				if (this.#open === null) {
					this.#done = true;
					return null;
				}
				this.#stream = this.#open(this.#streamOpts);
			}
			const ev = await this.#stream.__nextEvent();
			switch (ev.kind) {
				case 'checkpoint':
					continue;
				case 'item': {
					const frame = ev.value;
					switch (frame.kind) {
						case 'snapshot':
							this.#resetBuf = null;
							return { kind: 'reset', entries: frame.entries };
						case 'reset_start':
							this.#resetBuf = [];
							continue;
						case 'reset_chunk':
							if (this.#resetBuf !== null) {
								this.#resetBuf.push(...frame.entries);
							}
							continue;
						case 'reset_commit': {
							const entries = this.#resetBuf ?? [];
							this.#resetBuf = null;
							return { kind: 'reset', entries };
						}
						case 'upsert':
							if (this.#resetBuf !== null) {
								// Ignore stray deltas while buffering an incomplete reset.
								continue;
							}
							return {
								kind: 'patch',
								ops: [{ kind: 'upsert', key: frame.key, value: frame.value }],
							};
						case 'remove':
							if (this.#resetBuf !== null) {
								continue;
							}
							return {
								kind: 'patch',
								ops: [{ kind: 'remove', key: frame.key }],
							};
					}
					break;
				}
				case 'end': {
					this.#done = true;
					this.#stream = null;
					this.#resetBuf = null;
					return null;
				}
				case 'disconnected': {
					this.#stream = null;
					this.#resetBuf = null;
					if (this.#waiter === null || this.#open === null) {
						this.#done = true;
						throw new RpcError('disconnected', 'peer disconnected');
					}
					await this.#waiter.waitReady(
						this.#errorDecoders,
						this.#streamOpts.signal,
					);
					if (this.#done || this.#streamOpts.signal?.aborted) {
						throw new RpcError('cancelled', 'collection stream cancelled');
					}
					this.#onResync?.();
					this.#stream = this.#open(this.#streamOpts);
					continue;
				}
				case 'lagged': {
					this.#stream = null;
					this.#resetBuf = null;
					if (this.#open === null) {
						this.#done = true;
						throw new RpcError('lagged', 'collection stream lagged');
					}
					this.#onResync?.();
					this.#stream = this.#open(this.#streamOpts);
					continue;
				}
				case 'error': {
					this.#done = true;
					this.#stream = null;
					this.#resetBuf = null;
					throw ev.error;
				}
			}
		}
	}

	/**
	 * Wait until the initial snapshot (`reset`) arrives and return its entries.
	 *
	 * The initial `reset` update is preserved for a subsequent `drive(backend)`
	 * or `for await` loop so no state is lost.
	 */
	ready(): Promise<Array<readonly [K, V]>> {
		if (this.#readyPromise !== null) {
			return this.#readyPromise;
		}
		this.#readyPromise = (async () => {
			while (true) {
				const update = await this.#nextUpdate();
				if (update === null) {
					throw new RpcError(
						'protocol',
						'collection stream ended before initial snapshot',
					);
				}
				if (update.kind === 'reset') {
					this.#peeked = update;
					return update.entries;
				}
			}
		})();
		return this.#readyPromise;
	}

	async next(): Promise<IteratorResult<CollectionUpdate<K, V>, void>> {
		if (this.#peeked !== null) {
			const update = this.#peeked;
			this.#peeked = null;
			return { value: update, done: false };
		}
		const update = await this.#nextUpdate();
		if (update === null) {
			return { value: undefined, done: true };
		}
		return { value: update, done: false };
	}

	async drive(backend: CollectionBackend<K, V>): Promise<void> {
		for await (const update of this) {
			if (update.kind === 'reset') {
				backend.reset(update.entries);
			} else {
				backend.patch(update.ops);
			}
		}
	}

	[Symbol.asyncIterator](): AsyncIterableIterator<CollectionUpdate<K, V>> {
		if (this.#started) {
			throw new RpcError(
				'protocol',
				'CollectionStream can only be iterated once',
			);
		}
		this.#started = true;
		return {
			[Symbol.asyncIterator]() {
				return this;
			},
			next: () => this.next(),
			return: (): Promise<IteratorResult<CollectionUpdate<K, V>, void>> => {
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
		this.#resetBuf = null;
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

export const collection = {
	serializeFrame<K, V>(
		frame: CollectionFrame<K, V>,
		output: EncodeOutput,
		serK: (key: K, output: EncodeOutput) => void,
		serV: (value: V, output: EncodeOutput) => void,
	): void {
		let wire: WireCollectionFrame.Ty;
		switch (frame.kind) {
			case 'snapshot':
				wire = {
					kind: 'snapshot',
					value: frame.entries.map(([k, v]) => ({
						key: output.subEncode((o) => serK(k, o)),
						value: output.subEncode((o) => serV(v, o)),
					})),
				};
				break;
			case 'reset_start':
				wire = { kind: 'reset_start' };
				break;
			case 'reset_chunk':
				wire = {
					kind: 'reset_chunk',
					value: frame.entries.map(([k, v]) => ({
						key: output.subEncode((o) => serK(k, o)),
						value: output.subEncode((o) => serV(v, o)),
					})),
				};
				break;
			case 'reset_commit':
				wire = { kind: 'reset_commit' };
				break;
			case 'upsert':
				wire = {
					kind: 'upsert',
					value: {
						key: output.subEncode((o) => serK(frame.key, o)),
						value: output.subEncode((o) => serV(frame.value, o)),
					},
				};
				break;
			case 'remove':
				wire = {
					kind: 'remove',
					value: output.subEncode((o) => serK(frame.key, o)),
				};
				break;
		}
		WireCollectionFrame.serialize(wire, output);
	},

	deserializeFrame<K, V>(
		input: DecodeInput,
		deK: (input: DecodeInput) => K,
		deV: (input: DecodeInput) => V,
	): CollectionFrame<K, V> {
		const wire = WireCollectionFrame.deserialize(input);
		switch (wire.kind) {
			case 'snapshot':
				return {
					kind: 'snapshot',
					entries: wire.value.map((e) =>
						[
							input.subDecode(e.key, deK),
							input.subDecode(e.value, deV),
						] as const
					),
				};
			case 'reset_start':
				return { kind: 'reset_start' };
			case 'reset_chunk':
				return {
					kind: 'reset_chunk',
					entries: wire.value.map((e) =>
						[
							input.subDecode(e.key, deK),
							input.subDecode(e.value, deV),
						] as const
					),
				};
			case 'reset_commit':
				return { kind: 'reset_commit' };
			case 'upsert':
				return {
					kind: 'upsert',
					key: input.subDecode(wire.value.key, deK),
					value: input.subDecode(wire.value.value, deV),
				};
			case 'remove':
				return {
					kind: 'remove',
					key: input.subDecode(wire.value, deK),
				};
		}
	},
};
