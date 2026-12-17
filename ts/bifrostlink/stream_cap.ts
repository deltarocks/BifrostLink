import { Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import {
	CapHandle,
	type CapMethodFlags,
	deserialize as deserializeCap,
	type DynCall,
	type DynCapServer,
	type Encoded,
	serialize as serializeCap,
} from './cap.ts';
import {
	type ErrorDecoder,
	type ErrorEncoder,
	RawThrownError,
	RpcError,
	type WireErrorTy,
	wireFailureToRpcError,
} from './error.ts';
import {
	INTERFACE_ID as WIRE_STREAM_INTERFACE_ID,
	INTERFACE_NAME as WIRE_STREAM_INTERFACE_NAME,
	method as wireStreamMethod,
} from './generated/bifrostlink/Stream.ts';
import * as WirePullRequest from './generated/bifrostlink/Stream__rpc/pull/Request.ts';
import * as WireStreamBatch from './generated/StreamBatch.ts';
import type * as WireStreamStep from './generated/StreamStep.ts';
import { type DecodeInput, type EncodeOutput } from './resource.ts';

export const DEFAULT_STREAM_WINDOW = 32;
export const DEFAULT_COMPACT_MAX = 256;
export const DEFAULT_COALESCE_BYTES = 65_536;

export const STREAM_INTERFACE_ID = WIRE_STREAM_INTERFACE_ID;
export const STREAM_INTERFACE_NAME = WIRE_STREAM_INTERFACE_NAME;
export const STREAM_PULL_METHOD = wireStreamMethod.pull;

const STREAM_BATCH_MAX_BYTES = 64 * 1024;
const EMPTY_ENCODERS: ReadonlyMap<number, ErrorEncoder> = new Map();
const EMPTY_DECODERS: ReadonlyMap<number, ErrorDecoder> = new Map();
const EMPTY_BYTES = new Uint8Array(0);
const textEncoder = new TextEncoder();

export type OverflowPolicy =
	| { kind: 'block' }
	| { kind: 'lag'; max: number }
	| { kind: 'conflate' }
	| { kind: 'compact'; max: number; collection?: boolean }
	| { kind: 'coalesce'; maxBytes: number };

export type StreamOptions = {
	window?: number;
	signal?: AbortSignal;
};

export type PushResult = 'ok' | 'lagged' | 'closed';

export type StreamCursorOf<T> = T extends readonly [infer C, unknown]
	? C | Uint8Array
	: Uint8Array;

export type StreamCleanup = () => void;

export type StreamSinkSetup<T> = (
	sink: StreamSink<T>,
	signal: AbortSignal,
) => void | StreamCleanup | Promise<void | StreamCleanup>;

export type StreamNextEvent<T> =
	| { kind: 'item'; value: T }
	| { kind: 'checkpoint'; cursor: Uint8Array }
	| { kind: 'end' }
	| { kind: 'disconnected' }
	| { kind: 'lagged' }
	| { kind: 'error'; error: unknown };

type StreamCapPoll =
	| { kind: 'item'; value: unknown }
	| { kind: 'checkpoint'; cursor: Uint8Array }
	| { kind: 'end' }
	| { kind: 'lagged' }
	| { kind: 'error'; error: unknown };

type BufferItem<T> =
	| { kind: 'item'; value: T }
	| { kind: 'checkpoint'; cursor: unknown };

function encodeCursorValue(
	cursor: unknown,
	encoder: ((cursor: unknown, output: Output) => void) | null,
): Uint8Array {
	if (cursor instanceof Uint8Array) {
		return cursor;
	}
	if (cursor === undefined || cursor === null) {
		return EMPTY_BYTES;
	}
	if (encoder !== null) {
		const out = new Output();
		encoder(cursor, out);
		return out.into_inner();
	}
	throw new RpcError(
		'encode',
		'checkpoint cursor requires a cursor encoder or Uint8Array',
	);
}

function normalizeMapKey(key: unknown): unknown {
	if (
		typeof key === 'string' ||
		typeof key === 'number' ||
		typeof key === 'bigint' ||
		typeof key === 'boolean' ||
		key === null ||
		key === undefined
	) {
		return key;
	}
	if (key instanceof Uint8Array) {
		let s = 'u8:';
		for (let i = 0; i < key.length; i++) {
			s += key[i].toString(16).padStart(2, '0');
		}
		return s;
	}
	try {
		return 'json:' + JSON.stringify(
			key,
			(_k, v) => typeof v === 'bigint' ? `bi:${v.toString()}` : v,
		);
	} catch {
		return key;
	}
}

function coalesceByteLength(value: unknown): number {
	if (value instanceof Uint8Array) {
		return value.byteLength;
	}
	if (typeof value === 'string') {
		return textEncoder.encode(value).byteLength;
	}
	if (Array.isArray(value) && value.length === 2) {
		return coalesceByteLength(value[1]);
	}
	throw new RpcError(
		'protocol',
		'coalesce overflow requires Uint8Array, string, or [cursor, Uint8Array | string] items',
	);
}

function mergeCoalesceValues(prev: unknown, next: unknown): unknown {
	if (prev instanceof Uint8Array && next instanceof Uint8Array) {
		if (prev.byteLength === 0) return next;
		if (next.byteLength === 0) return prev;
		const merged = new Uint8Array(prev.byteLength + next.byteLength);
		merged.set(prev, 0);
		merged.set(next, prev.byteLength);
		return merged;
	}
	if (typeof prev === 'string' && typeof next === 'string') {
		return prev + next;
	}
	if (
		Array.isArray(prev) &&
		prev.length === 2 &&
		Array.isArray(next) &&
		next.length === 2
	) {
		return [next[0], mergeCoalesceValues(prev[1], next[1])] as const;
	}
	throw new RpcError('protocol', 'mismatched item types in coalesce stream');
}

function collectionFrameAction(
	item: unknown,
): { kind: 'keyed'; key: unknown } | { kind: 'reset_clear' } | {
	kind: 'ordered';
} | null {
	if (typeof item !== 'object' || item === null || !('kind' in item)) {
		return null;
	}
	const frame = item as { kind: string; key?: unknown };
	switch (frame.kind) {
		case 'upsert':
		case 'remove':
			return { kind: 'keyed', key: frame.key };
		case 'snapshot':
		case 'reset_start':
			return { kind: 'reset_clear' };
		case 'reset_chunk':
		case 'reset_commit':
			return { kind: 'ordered' };
		default:
			return null;
	}
}

class WaiterList {
	#waiters: Array<() => void> = [];

	wait(signal?: AbortSignal): Promise<void> {
		if (signal?.aborted) {
			return Promise.reject(
				new RpcError('cancelled', 'operation cancelled'),
			);
		}
		return new Promise<void>((resolve, reject) => {
			let settled = false;
			const onWake = () => {
				if (settled) return;
				settled = true;
				signal?.removeEventListener('abort', onAbort);
				resolve();
			};
			const onAbort = () => {
				if (settled) return;
				settled = true;
				const idx = this.#waiters.indexOf(onWake);
				if (idx >= 0) this.#waiters.splice(idx, 1);
				reject(new RpcError('cancelled', 'operation cancelled'));
			};
			this.#waiters.push(onWake);
			signal?.addEventListener('abort', onAbort, { once: true });
		});
	}

	notifyOne(): void {
		const w = this.#waiters.shift();
		w?.();
	}

	notifyAll(): void {
		const list = this.#waiters.splice(0);
		for (const w of list) {
			w();
		}
	}
}

class FifoLock {
	#locked = false;
	#waiters: Array<{ wake: () => void; cancelled: boolean }> = [];

	acquireSync(signal?: AbortSignal): Promise<() => void> {
		if (signal?.aborted) {
			return Promise.reject(
				new RpcError('cancelled', 'pull cancelled'),
			);
		}
		if (!this.#locked) {
			this.#locked = true;
			return Promise.resolve(() => this.#release());
		}
		return new Promise<() => void>((resolve, reject) => {
			const entry = {
				cancelled: false,
				wake: () => {
					signal?.removeEventListener('abort', onAbort);
					resolve(() => this.#release());
				},
			};
			const onAbort = () => {
				entry.cancelled = true;
				const idx = this.#waiters.indexOf(entry);
				if (idx >= 0) this.#waiters.splice(idx, 1);
				reject(new RpcError('cancelled', 'pull cancelled'));
			};
			this.#waiters.push(entry);
			signal?.addEventListener('abort', onAbort, { once: true });
		});
	}

	#release(): void {
		while (this.#waiters.length > 0) {
			const next = this.#waiters.shift()!;
			if (!next.cancelled) {
				next.wake();
				return;
			}
		}
		this.#locked = false;
	}
}

class StreamBuffer<T> {
	policy: OverflowPolicy;
	explicitPolicy: boolean;
	readonly capacity: number;
	cursorEncoder: ((cursor: unknown, output: Output) => void) | null = null;

	#fifo: Array<BufferItem<T>> = [];
	#conflateSlot: { has: boolean; value: T | undefined } = {
		has: false,
		value: undefined,
	};
	#compactOrdered: Array<BufferItem<T>> = [];
	#compactMap = new Map<unknown, T>();
	#coalesceSlot: { has: boolean; value: T | undefined; bytes: number } = {
		has: false,
		value: undefined,
		bytes: 0,
	};
	#pendingCheckpoints: unknown[] = [];

	#ended = false;
	#lagged = false;
	#failed: { has: boolean; error: unknown } = { has: false, error: undefined };
	#consumerClosed = false;
	#exported = false;

	readonly #abort = new AbortController();
	#closedResolve!: () => void;
	readonly closed: Promise<void>;

	#itemWaiters = new WaiterList();
	#spaceWaiters = new WaiterList();

	#lazySource: AsyncIterable<T> | null = null;
	#lazyIter: AsyncIterator<T> | null = null;
	#pumpStarted = false;

	constructor(
		policy: OverflowPolicy,
		explicitPolicy: boolean,
		capacity: number = DEFAULT_STREAM_WINDOW,
		lazySource: AsyncIterable<T> | null = null,
	) {
		this.policy = policy;
		this.explicitPolicy = explicitPolicy;
		this.capacity = Math.max(1, capacity);
		this.#lazySource = lazySource;
		this.closed = new Promise<void>((resolve) => {
			this.#closedResolve = resolve;
		});
	}

	get signal(): AbortSignal {
		return this.#abort.signal;
	}

	get isClosed(): boolean {
		return this.#consumerClosed || this.#ended || this.#lagged ||
			this.#failed.has;
	}

	get exported(): boolean {
		return this.#exported;
	}

	markExported(): void {
		this.#exported = true;
	}

	setDefaultOverflow(policy: OverflowPolicy): void {
		if (this.explicitPolicy || this.#consumerClosed) {
			return;
		}
		if (this.policy.kind === policy.kind) {
			this.policy = policy;
			return;
		}
		// Migrate any items/checkpoints pushed synchronously before the handler returned.
		// Temporarily preserve producer terminal state (e.g. `sink.push(x); sink.end();`)
		// so buffered items are migrated rather than dropped as closed.
		const prevEnded = this.#ended;
		const prevFailed = this.#failed;
		this.#ended = false;
		this.#failed = { has: false, error: undefined };
		const prevEntries: Array<BufferItem<T>> = [];
		for (const raw of this.#pendingCheckpoints.splice(0)) {
			prevEntries.push({ kind: 'checkpoint', cursor: raw });
		}
		for (const entry of this.#fifo.splice(0)) {
			prevEntries.push(entry);
		}
		if (this.#conflateSlot.has) {
			prevEntries.push({ kind: 'item', value: this.#conflateSlot.value as T });
			this.#conflateSlot.has = false;
			this.#conflateSlot.value = undefined;
		}
		for (const entry of this.#compactOrdered.splice(0)) {
			prevEntries.push(entry);
		}
		for (const v of this.#compactMap.values()) {
			prevEntries.push({ kind: 'item', value: v });
		}
		this.#compactMap.clear();
		if (this.#coalesceSlot.has) {
			prevEntries.push({ kind: 'item', value: this.#coalesceSlot.value as T });
			this.#coalesceSlot.has = false;
			this.#coalesceSlot.value = undefined;
			this.#coalesceSlot.bytes = 0;
		}
		this.policy = policy;
		for (const entry of prevEntries) {
			if (entry.kind === 'checkpoint') {
				this.checkpoint(entry.cursor);
			} else {
				const res = this.#pushInternal(entry.value, undefined, false);
				if (res !== 'ok') {
					break;
				}
			}
		}
		if (!this.#lagged) {
			this.#ended = prevEnded;
			this.#failed = prevFailed;
		}
	}

	#fifoItemCount(): number {
		let count = 0;
		for (const entry of this.#fifo) {
			if (entry.kind === 'item') {
				count++;
			}
		}
		return count;
	}

	setCursorEncoder(
		encoder: (cursor: unknown, output: Output) => void,
	): void {
		this.cursorEncoder = encoder;
	}

	#ensurePumpIfNeeded(): void {
		if (this.#lazySource === null || this.#pumpStarted) {
			return;
		}
		if (this.policy.kind === 'block') {
			return;
		}
		this.#pumpStarted = true;
		const src = this.#lazySource;
		this.#lazySource = null;
		void (async () => {
			let iter: AsyncIterator<T> | null = null;
			try {
				iter = src[Symbol.asyncIterator]();
				while (!this.isClosed) {
					const step = await this.#nextWithAbort(iter);
					if (step === null) {
						return;
					}
					if (step.done) {
						this.end();
						return;
					}
					const res = this.push(step.value);
					if (res !== 'ok') {
						await iter.return?.().catch(() => {});
						return;
					}
				}
				await iter.return?.().catch(() => {});
			} catch (e) {
				if (!this.#consumerClosed) {
					this.fail(e);
				}
			}
		})();
	}

	async #nextWithAbort(
		iter: AsyncIterator<T>,
	): Promise<IteratorResult<T> | null> {
		if (this.#consumerClosed || this.#abort.signal.aborted) {
			await iter.return?.().catch(() => {});
			return null;
		}
		let onAbort: (() => void) | null = null;
		const abortPromise = new Promise<null>((resolve) => {
			onAbort = () => resolve(null);
			this.#abort.signal.addEventListener('abort', onAbort, { once: true });
		});
		const nextPromise = iter.next();
		const res = await Promise.race([nextPromise, abortPromise]);
		if (onAbort !== null) {
			this.#abort.signal.removeEventListener('abort', onAbort);
		}
		if (res === null) {
			nextPromise.catch(() => {});
			await iter.return?.().catch(() => {});
			return null;
		}
		return res;
	}

	#clearPending(): void {
		this.#fifo.length = 0;
		this.#conflateSlot.has = false;
		this.#conflateSlot.value = undefined;
		this.#compactOrdered.length = 0;
		this.#compactMap.clear();
		this.#coalesceSlot.has = false;
		this.#coalesceSlot.value = undefined;
		this.#coalesceSlot.bytes = 0;
		this.#pendingCheckpoints.length = 0;
	}

	push(value: T): PushResult {
		return this.#pushInternal(value, undefined, false);
	}

	pushKeyed(key: unknown, value: T): PushResult {
		return this.#pushInternal(value, key, true);
	}

	#pushInternal(value: T, explicitKey: unknown, hasKey: boolean): PushResult {
		if (this.#consumerClosed || this.#ended || this.#failed.has) {
			return 'closed';
		}
		if (this.#lagged) {
			return 'lagged';
		}
		switch (this.policy.kind) {
			case 'block': {
				this.#fifo.push({ kind: 'item', value });
				this.#itemWaiters.notifyOne();
				return 'ok';
			}
			case 'lag': {
				if (this.#fifoItemCount() >= Math.max(1, this.policy.max)) {
					this.#clearPending();
					this.#lagged = true;
					this.#triggerClosed();
					this.#itemWaiters.notifyAll();
					this.#spaceWaiters.notifyAll();
					return 'lagged';
				}
				this.#fifo.push({ kind: 'item', value });
				this.#itemWaiters.notifyOne();
				return 'ok';
			}
			case 'conflate': {
				this.#conflateSlot.has = true;
				this.#conflateSlot.value = value;
				this.#itemWaiters.notifyOne();
				return 'ok';
			}
			case 'compact': {
				if (hasKey) {
					const k = normalizeMapKey(explicitKey);
					if (
						!this.#compactMap.has(k) &&
						this.#compactMap.size >= this.policy.max
					) {
						this.#clearPending();
						this.#lagged = true;
						this.#triggerClosed();
						this.#itemWaiters.notifyAll();
						this.#spaceWaiters.notifyAll();
						return 'lagged';
					}
					this.#compactMap.set(k, value);
					this.#itemWaiters.notifyOne();
					return 'ok';
				}
				if (this.policy.collection) {
					const action = collectionFrameAction(value);
					if (action !== null) {
						if (action.kind === 'reset_clear') {
							this.#compactOrdered.length = 0;
							this.#compactMap.clear();
							this.#compactOrdered.push({ kind: 'item', value });
							this.#itemWaiters.notifyOne();
							return 'ok';
						}
						if (action.kind === 'ordered') {
							this.#compactOrdered.push({ kind: 'item', value });
							this.#itemWaiters.notifyOne();
							return 'ok';
						}
						const k = normalizeMapKey(action.key);
						if (
							!this.#compactMap.has(k) &&
							this.#compactMap.size >= this.policy.max
						) {
							this.#clearPending();
							this.#lagged = true;
							this.#triggerClosed();
							this.#itemWaiters.notifyAll();
							this.#spaceWaiters.notifyAll();
							return 'lagged';
						}
						this.#compactMap.set(k, value);
						this.#itemWaiters.notifyOne();
						return 'ok';
					}
				}
				if (this.#compactOrdered.length >= this.policy.max) {
					this.#clearPending();
					this.#lagged = true;
					this.#triggerClosed();
					this.#itemWaiters.notifyAll();
					this.#spaceWaiters.notifyAll();
					return 'lagged';
				}
				this.#compactOrdered.push({ kind: 'item', value });
				this.#itemWaiters.notifyOne();
				return 'ok';
			}
			case 'coalesce': {
				const addBytes = coalesceByteLength(value);
				if (this.#coalesceSlot.has) {
					if (this.#coalesceSlot.bytes + addBytes > this.policy.maxBytes) {
						this.#clearPending();
						this.#lagged = true;
						this.#triggerClosed();
						this.#itemWaiters.notifyAll();
						this.#spaceWaiters.notifyAll();
						return 'lagged';
					}
					this.#coalesceSlot.value = mergeCoalesceValues(
						this.#coalesceSlot.value,
						value,
					) as T;
					this.#coalesceSlot.bytes += addBytes;
				} else {
					if (addBytes > this.policy.maxBytes) {
						this.#clearPending();
						this.#lagged = true;
						this.#triggerClosed();
						this.#itemWaiters.notifyAll();
						this.#spaceWaiters.notifyAll();
						return 'lagged';
					}
					this.#coalesceSlot.has = true;
					this.#coalesceSlot.value = value;
					this.#coalesceSlot.bytes = addBytes;
				}
				this.#itemWaiters.notifyOne();
				return 'ok';
			}
		}
	}

	async send(value: T, signal?: AbortSignal): Promise<void> {
		await this.#sendInternal(value, undefined, false, signal);
	}

	async sendKeyed(
		key: unknown,
		value: T,
		signal?: AbortSignal,
	): Promise<void> {
		await this.#sendInternal(value, key, true, signal);
	}

	async #sendInternal(
		value: T,
		explicitKey: unknown,
		hasKey: boolean,
		signal?: AbortSignal,
	): Promise<void> {
		while (true) {
			if (this.#consumerClosed || this.#ended || this.#failed.has) {
				throw new RpcError('cancelled', 'stream is closed');
			}
			if (this.#lagged) {
				throw new RpcError('lagged', 'stream lagged');
			}
			if (this.policy.kind === 'block') {
				if (this.#fifoItemCount() < this.capacity) {
					this.#fifo.push({ kind: 'item', value });
					this.#itemWaiters.notifyOne();
					return;
				}
				await this.#spaceWaiters.wait(signal);
				continue;
			}
			if (this.policy.kind === 'lag') {
				if (this.#fifoItemCount() >= Math.max(1, this.policy.max)) {
					await this.#spaceWaiters.wait(signal);
					continue;
				}
			}
			if (this.policy.kind === 'coalesce') {
				const addBytes = coalesceByteLength(value);
				if (
					this.#coalesceSlot.has &&
					this.#coalesceSlot.bytes + addBytes > this.policy.maxBytes
				) {
					await this.#spaceWaiters.wait(signal);
					continue;
				}
			}
			const res = this.#pushInternal(value, explicitKey, hasKey);
			if (res === 'ok') return;
			if (res === 'lagged') {
				throw new RpcError('lagged', 'stream lagged');
			}
			throw new RpcError('cancelled', 'stream is closed');
		}
	}

	checkpoint(cursor: unknown): boolean {
		if (
			this.#consumerClosed || this.#ended || this.#lagged || this.#failed.has
		) {
			return false;
		}
		if (this.policy.kind === 'block' || this.policy.kind === 'lag') {
			this.#fifo.push({ kind: 'checkpoint', cursor });
		} else {
			this.#pendingCheckpoints.push(cursor);
		}
		this.#itemWaiters.notifyOne();
		return true;
	}

	end(): void {
		if (this.#ended || this.#lagged || this.#failed.has) {
			return;
		}
		this.#ended = true;
		this.#itemWaiters.notifyAll();
		this.#spaceWaiters.notifyAll();
		this.#closedResolve();
	}

	fail(error: unknown): void {
		if (this.#ended || this.#lagged || this.#failed.has) {
			return;
		}
		this.#failed = { has: true, error };
		this.#itemWaiters.notifyAll();
		this.#spaceWaiters.notifyAll();
		this.#closedResolve();
	}

	closeConsumer(): void {
		if (this.#consumerClosed) {
			return;
		}
		this.#consumerClosed = true;
		this.#clearPending();
		this.#triggerClosed();
		this.#itemWaiters.notifyAll();
		this.#spaceWaiters.notifyAll();
		if (this.#lazyIter !== null) {
			const iter = this.#lazyIter;
			this.#lazyIter = null;
			void iter.return?.().catch(() => {});
		}
		this.#lazySource = null;
	}

	revokeConsumer(reason: WireErrorTy): void {
		const err = reason.kind === 'thrown'
			? new RawThrownError(
				reason.value.id,
				reason.value.name,
				reason.value.message,
				reason.value.body,
			)
			: wireFailureToRpcError(reason.value);
		if (!this.#ended && !this.#lagged && !this.#failed.has) {
			this.#failed = { has: true, error: err };
		}
		this.#consumerClosed = true;
		this.#clearPending();
		this.#triggerClosed();
		this.#itemWaiters.notifyAll();
		this.#spaceWaiters.notifyAll();
		if (this.#lazyIter !== null) {
			const iter = this.#lazyIter;
			this.#lazyIter = null;
			void iter.return?.().catch(() => {});
		}
		this.#lazySource = null;
	}

	linkAbort(ctrl: AbortController): void {
		if (this.#abort.signal.aborted) {
			ctrl.abort();
		} else {
			this.#abort.signal.addEventListener('abort', () => ctrl.abort(), {
				once: true,
			});
		}
	}

	#triggerClosed(): void {
		if (!this.#abort.signal.aborted) {
			this.#abort.abort();
		}
		this.#closedResolve();
	}

	#tryPopItemOrCheckpoint():
		| { kind: 'item'; value: unknown }
		| { kind: 'checkpoint'; cursor: Uint8Array }
		| null {
		if (this.#pendingCheckpoints.length > 0) {
			const raw = this.#pendingCheckpoints.shift()!;
			const cursor = encodeCursorValue(raw, this.cursorEncoder);
			return { kind: 'checkpoint', cursor };
		}
		if (this.#fifo.length > 0) {
			const entry = this.#fifo.shift()!;
			this.#spaceWaiters.notifyOne();
			if (entry.kind === 'checkpoint') {
				const cursor = encodeCursorValue(entry.cursor, this.cursorEncoder);
				return { kind: 'checkpoint', cursor };
			}
			return { kind: 'item', value: entry.value };
		}
		if (this.#conflateSlot.has) {
			const value = this.#conflateSlot.value;
			this.#conflateSlot.has = false;
			this.#conflateSlot.value = undefined;
			return { kind: 'item', value };
		}
		if (this.#compactOrdered.length > 0) {
			const entry = this.#compactOrdered.shift()!;
			if (entry.kind === 'checkpoint') {
				const cursor = encodeCursorValue(entry.cursor, this.cursorEncoder);
				return { kind: 'checkpoint', cursor };
			}
			return { kind: 'item', value: entry.value };
		}
		if (this.#compactMap.size > 0) {
			const first = this.#compactMap.entries().next();
			if (!first.done) {
				const [k, value] = first.value;
				this.#compactMap.delete(k);
				return { kind: 'item', value };
			}
		}
		if (this.#coalesceSlot.has) {
			const value = this.#coalesceSlot.value;
			this.#coalesceSlot.has = false;
			this.#coalesceSlot.value = undefined;
			this.#coalesceSlot.bytes = 0;
			this.#spaceWaiters.notifyAll();
			return { kind: 'item', value };
		}
		return null;
	}

	#tryDequeue(): StreamCapPoll | null {
		if (this.#lagged) {
			return { kind: 'lagged' };
		}
		const entry = this.#tryPopItemOrCheckpoint();
		if (entry !== null) {
			return entry;
		}
		if (this.#failed.has) {
			return { kind: 'error', error: this.#failed.error };
		}
		if (this.#ended || this.#consumerClosed) {
			return { kind: 'end' };
		}
		return null;
	}

	/**
	 * Non-blocking pop for micro-batching additional ready items after the first item.
	 * Preserves pending errors/lag for the next pull so items before an error arrive first.
	 */
	tryNextForBatch():
		| { kind: 'item'; value: unknown }
		| { kind: 'checkpoint'; cursor: Uint8Array }
		| { kind: 'end' }
		| null {
		if (this.#lazySource !== null && this.policy.kind === 'block') {
			return null;
		}
		if (this.#lagged) {
			return null;
		}
		const entry = this.#tryPopItemOrCheckpoint();
		if (entry !== null) {
			return entry;
		}
		if (!this.#failed.has && (this.#ended || this.#consumerClosed)) {
			return { kind: 'end' };
		}
		return null;
	}

	async pullNext(signal?: AbortSignal): Promise<StreamCapPoll> {
		this.#ensurePumpIfNeeded();
		if (this.#lazySource !== null && this.policy.kind === 'block') {
			if (this.#consumerClosed || signal?.aborted) {
				this.closeConsumer();
				return { kind: 'end' };
			}
			if (this.#lazyIter === null) {
				this.#lazyIter = this.#lazySource[Symbol.asyncIterator]();
			}
			try {
				let onSignalAbort: (() => void) | null = null;
				let onConsumerClose: (() => void) | null = null;
				const raceList: Array<Promise<IteratorResult<T> | 'aborted'>> = [
					this.#lazyIter.next(),
				];
				if (signal !== undefined) {
					raceList.push(
						new Promise<'aborted'>((resolve) => {
							onSignalAbort = () => resolve('aborted');
							signal.addEventListener('abort', onSignalAbort, { once: true });
						}),
					);
				}
				raceList.push(
					new Promise<'aborted'>((resolve) => {
						onConsumerClose = () => resolve('aborted');
						this.#abort.signal.addEventListener('abort', onConsumerClose, {
							once: true,
						});
					}),
				);
				const step = await Promise.race(raceList);
				if (onSignalAbort !== null) {
					signal?.removeEventListener('abort', onSignalAbort);
				}
				if (onConsumerClose !== null) {
					this.#abort.signal.removeEventListener('abort', onConsumerClose);
				}
				if (step === 'aborted') {
					raceList[0].catch(() => {});
					this.closeConsumer();
					return { kind: 'end' };
				}
				if (step.done) {
					this.#lazyIter = null;
					this.#lazySource = null;
					this.end();
					return { kind: 'end' };
				}
				return { kind: 'item', value: step.value };
			} catch (e) {
				this.#lazyIter = null;
				this.#lazySource = null;
				this.fail(e);
				return { kind: 'error', error: e };
			}
		}

		while (true) {
			const ready = this.#tryDequeue();
			if (ready !== null) {
				return ready;
			}
			if (signal?.aborted) {
				return { kind: 'end' };
			}
			try {
				await this.#itemWaiters.wait(signal);
			} catch {
				return { kind: 'end' };
			}
		}
	}
}

export class StreamSink<T> {
	readonly #buf: StreamBuffer<T>;

	constructor(buf: StreamBuffer<T>) {
		this.#buf = buf;
	}

	push(item: T): PushResult {
		return this.#buf.push(item);
	}

	send(item: T, signal?: AbortSignal): Promise<void> {
		return this.#buf.send(item, signal);
	}

	ready(): boolean {
		return this.#buf.checkpoint(EMPTY_BYTES);
	}

	checkpoint(cursor: StreamCursorOf<T>): boolean {
		return this.#buf.checkpoint(cursor);
	}

	end(): void {
		this.#buf.end();
	}

	fail(error: unknown): void {
		this.#buf.fail(error);
	}

	get signal(): AbortSignal {
		return this.#buf.signal;
	}

	get closed(): Promise<void> {
		return this.#buf.closed;
	}

	get isClosed(): boolean {
		return this.#buf.isClosed;
	}
}

export class KeyedStreamSink<K, T> {
	readonly #buf: StreamBuffer<T>;

	constructor(buf: StreamBuffer<T>) {
		this.#buf = buf;
	}

	push(key: K, item: T): PushResult {
		return this.#buf.pushKeyed(key, item);
	}

	send(key: K, item: T, signal?: AbortSignal): Promise<void> {
		return this.#buf.sendKeyed(key, item, signal);
	}

	ready(): boolean {
		return this.#buf.checkpoint(EMPTY_BYTES);
	}

	checkpoint(cursor: StreamCursorOf<T>): boolean {
		return this.#buf.checkpoint(cursor);
	}

	end(): void {
		this.#buf.end();
	}

	fail(error: unknown): void {
		this.#buf.fail(error);
	}

	get signal(): AbortSignal {
		return this.#buf.signal;
	}

	get closed(): Promise<void> {
		return this.#buf.closed;
	}

	get isClosed(): boolean {
		return this.#buf.isClosed;
	}
}

export class StreamCapServer implements DynCapServer {
	readonly interfaceId = STREAM_INTERFACE_ID;
	readonly interfaceName = STREAM_INTERFACE_NAME;

	readonly #buf: StreamBuffer<unknown>;
	readonly #pullLock = new FifoLock();
	readonly #encodeItem: (item: unknown, output: EncodeOutput) => void;
	readonly #errorEncoders: ReadonlyMap<number, ErrorEncoder>;
	#stickyTerminal: { kind: 'end' } | { kind: 'error'; error: unknown } | null =
		null;

	constructor(
		buf: StreamBuffer<unknown>,
		encodeItem: (item: unknown, output: EncodeOutput) => void,
		errorEncoders: ReadonlyMap<number, ErrorEncoder> = EMPTY_ENCODERS,
	) {
		this.#buf = buf;
		this.#encodeItem = encodeItem;
		this.#errorEncoders = errorEncoders;
	}

	methodFlags(id: number): CapMethodFlags | undefined {
		if (id === STREAM_PULL_METHOD) {
			return { kind: 'request', cancel: true, bulk: true };
		}
		return undefined;
	}

	errorEncoders(_id: number): ReadonlyMap<number, ErrorEncoder> {
		return this.#errorEncoders;
	}

	dispatchRequest(
		id: number,
		call: DynCall,
		signal: AbortSignal,
	): Promise<Encoded> {
		if (id !== STREAM_PULL_METHOD) {
			return Promise.reject(
				new RpcError('unknown_method', 'unknown Stream method'),
			);
		}
		const req = call.decode(WirePullRequest.deserialize);
		const max = req.max;
		if (max <= 0) {
			return Promise.reject(
				new RpcError('protocol', 'Stream::pull max must be > 0'),
			);
		}
		// Synchronously enqueue in FIFO arrival order before awaiting!
		const lockPromise = this.#pullLock.acquireSync(signal);
		return (async () => {
			const release = await lockPromise;
			try {
				if (this.#stickyTerminal !== null) {
					if (this.#stickyTerminal.kind === 'end') {
						return call.encode((out) =>
							WireStreamBatch.serialize({ steps: [{ kind: 'end' }] }, out)
						);
					}
					throw this.#stickyTerminal.error;
				}
				const first = await this.#buf.pullNext(signal);
				if (signal.aborted) {
					throw new RpcError('cancelled', 'pull cancelled');
				}
				if (first.kind === 'end') {
					this.#stickyTerminal = { kind: 'end' };
					return call.encode((out) =>
						WireStreamBatch.serialize({ steps: [{ kind: 'end' }] }, out)
					);
				}
				if (first.kind === 'lagged') {
					const err = new RpcError('lagged', 'stream lagged');
					this.#stickyTerminal = { kind: 'error', error: err };
					throw err;
				}
				if (first.kind === 'error') {
					this.#stickyTerminal = { kind: 'error', error: first.error };
					throw first.error;
				}

				return call.encode((out) => {
					const steps: WireStreamStep.Ty[] = [];
					let itemCount = 0;
					let totalBytes = 0;

					const appendEntry = (
						entry:
							| { kind: 'item'; value: unknown }
							| { kind: 'checkpoint'; cursor: Uint8Array },
					) => {
						if (entry.kind === 'item') {
							const bytes = out.subEncode((sub) =>
								this.#encodeItem(entry.value, sub)
							);
							totalBytes += bytes.byteLength;
							itemCount++;
							steps.push({ kind: 'item', value: bytes });
						} else {
							totalBytes += entry.cursor.byteLength;
							steps.push({ kind: 'checkpoint', value: entry.cursor });
						}
					};

					appendEntry(first);

					while (itemCount < max && totalBytes < STREAM_BATCH_MAX_BYTES) {
						const next = this.#buf.tryNextForBatch();
						if (next === null) break;
						if (next.kind === 'end') {
							this.#stickyTerminal = { kind: 'end' };
							steps.push({ kind: 'end' });
							break;
						}
						appendEntry(next);
					}

					WireStreamBatch.serialize({ steps }, out);
				});
			} finally {
				release();
			}
		})();
	}

	dispatchNotification(_id: number, _call: DynCall): Promise<void> {
		return Promise.resolve();
	}

	onRelease(): void {
		this.#buf.closeConsumer();
	}

	onRevoke(reason: WireErrorTy): void {
		const err = reason.kind === 'thrown'
			? new RawThrownError(
				reason.value.id,
				reason.value.name,
				reason.value.message,
				reason.value.body,
			)
			: wireFailureToRpcError(reason.value);
		this.#stickyTerminal = { kind: 'error', error: err };
		this.#buf.revokeConsumer(reason);
	}
}

type DecodedStep<T> =
	| { kind: 'item'; value: T }
	| { kind: 'checkpoint'; cursor: Uint8Array }
	| { kind: 'end' };

type InFlightPull<T> = {
	max: number;
	abort: AbortController;
	promise: Promise<DecodedStep<T>[]>;
};

class ActiveCapStream<T> {
	readonly handle: CapHandle;
	readonly #window: number;
	readonly #decode: (input: DecodeInput) => T;
	readonly #errorDecoders: ReadonlyMap<number, ErrorDecoder>;
	readonly #signal?: AbortSignal;
	readonly #onAbort?: () => void;
	readonly #onDispose?: () => void;

	#buffered: DecodedStep<T>[] = [];
	#inFlight: InFlightPull<T>[] = [];
	#inFlightMax = 0;
	#ended = false;
	#disposed = false;

	constructor(
		handle: CapHandle,
		window: number,
		decode: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		eagerStart: boolean,
		signal?: AbortSignal,
		onDispose?: () => void,
	) {
		this.handle = handle;
		this.#window = Math.max(1, window);
		this.#decode = decode;
		this.#errorDecoders = errorDecoders;
		this.#signal = signal;
		this.#onDispose = onDispose;

		if (signal !== undefined) {
			const onAbort = () => this.cancel();
			this.#onAbort = onAbort;
			if (signal.aborted) {
				this.cancel();
				return;
			}
			signal.addEventListener('abort', onAbort, { once: true });
		}

		if (eagerStart) {
			if (this.#window === 1) {
				this.#issuePull(1);
			} else {
				this.#maybeRefill();
			}
		}
	}

	#issuePull(max: number): void {
		if (this.#ended || this.#disposed) return;
		const count = Math.max(1, max);
		const abort = new AbortController();
		const promise = this.handle.request<DecodedStep<T>[]>(
			STREAM_PULL_METHOD,
			(out) => WirePullRequest.serialize({ max: count }, out),
			(input) => {
				const batch = WireStreamBatch.deserialize(input);
				const steps: DecodedStep<T>[] = [];
				for (const step of batch.steps) {
					if (step.kind === 'item') {
						steps.push({
							kind: 'item',
							value: input.subDecode(step.value, this.#decode),
						});
					} else if (step.kind === 'checkpoint') {
						steps.push({ kind: 'checkpoint', cursor: step.value });
					} else {
						steps.push({ kind: 'end' });
					}
				}
				return steps;
			},
			this.#errorDecoders,
			abort.signal,
			true,
		);
		// Prevent unhandled rejection if a pipelined pull fails before being awaited.
		promise.catch(() => {});
		this.#inFlightMax += count;
		this.#inFlight.push({ max: count, abort, promise });
	}

	#maybeRefill(): void {
		if (this.#ended || this.#disposed) return;
		if (this.#window === 1) {
			if (this.#buffered.length === 0 && this.#inFlight.length === 0) {
				this.#issuePull(1);
			}
			return;
		}
		const batchMax = Math.max(1, Math.floor(this.#window / 2));
		while (
			this.#inFlight.length < 2 &&
			this.#buffered.length + this.#inFlightMax <= Math.floor(this.#window / 2)
		) {
			this.#issuePull(batchMax);
		}
		if (this.#buffered.length === 0 && this.#inFlight.length === 0) {
			this.#issuePull(batchMax);
		}
	}

	async nextEvent(): Promise<StreamNextEvent<T>> {
		while (true) {
			if (this.#buffered.length > 0) {
				const step = this.#buffered.shift()!;
				if (step.kind === 'end') {
					this.#finish();
					return { kind: 'end' };
				}
				if (this.#window > 1) {
					this.#maybeRefill();
				}
				return step;
			}
			if (this.#ended) {
				return { kind: 'end' };
			}
			if (this.#signal?.aborted) {
				this.cancel();
				return {
					kind: 'error',
					error: this.#signal.reason instanceof Error
						? this.#signal.reason
						: new RpcError('cancelled', 'stream cancelled'),
				};
			}
			this.#maybeRefill();
			const front = this.#inFlight.shift();
			if (front === undefined) {
				this.#finish();
				return { kind: 'end' };
			}
			try {
				const steps = await front.promise;
				this.#inFlightMax = Math.max(0, this.#inFlightMax - front.max);
				if (steps.length > 0) {
					this.#buffered.push(...steps);
				}
			} catch (e) {
				this.#inFlightMax = Math.max(0, this.#inFlightMax - front.max);
				this.#finish();
				if (e instanceof RpcError && e.code === 'disconnected') {
					return { kind: 'disconnected' };
				}
				if (e instanceof RpcError && e.code === 'lagged') {
					return { kind: 'lagged' };
				}
				return { kind: 'error', error: e };
			}
		}
	}

	#finish(): void {
		this.#ended = true;
		for (const p of this.#inFlight) {
			p.abort.abort();
		}
		this.#inFlight.length = 0;
		this.#inFlightMax = 0;
		if (this.#signal !== undefined && this.#onAbort !== undefined) {
			this.#signal.removeEventListener('abort', this.#onAbort);
		}
		if (!this.#disposed) {
			this.#disposed = true;
			this.#onDispose?.();
			const st = this.handle.__inspect();
			if (
				st.kind === 'local' && st.server.interfaceId === STREAM_INTERFACE_ID
			) {
				st.server.onRelease?.();
			}
			this.handle.dispose();
		}
	}

	cancel(): void {
		this.#buffered.length = 0;
		this.#finish();
	}
}

type StreamState<T> =
	| { kind: 'local'; buf: StreamBuffer<T>; handle?: CapHandle }
	| {
		kind: 'lazy_cap';
		handle: CapHandle;
		decode: (input: DecodeInput) => T;
		errorDecoders: ReadonlyMap<number, ErrorDecoder>;
		options?: StreamOptions;
	}
	| { kind: 'active_cap'; active: ActiveCapStream<T> };

export class Stream<T> implements AsyncIterable<T>, Disposable {
	#state: StreamState<T>;
	#done = false;
	#started = false;
	#peeked: StreamNextEvent<T> | null = null;
	#readyPromise: Promise<void> | null = null;

	private constructor(state: StreamState<T>) {
		this.#state = state;
	}

	static from<T>(source: Stream<T> | AsyncIterable<T>): Stream<T> {
		if (source instanceof Stream) {
			return source;
		}
		const buf = new StreamBuffer<T>(
			{ kind: 'block' },
			false,
			DEFAULT_STREAM_WINDOW,
			source,
		);
		return new Stream<T>({ kind: 'local', buf });
	}

	static channel<T>(
		options?: { overflow?: OverflowPolicy; capacity?: number },
	): [Stream<T>, StreamSink<T>] {
		const policy = options?.overflow ?? { kind: 'block' };
		const explicit = options?.overflow !== undefined;
		const buf = new StreamBuffer<T>(
			policy,
			explicit,
			options?.capacity ?? DEFAULT_STREAM_WINDOW,
			null,
		);
		return [new Stream<T>({ kind: 'local', buf }), new StreamSink<T>(buf)];
	}

	/**
	 * Create a push-driven stream from a callback setup function.
	 *
	 * The optional cleanup function returned by `setup` runs at most once when
	 * the stream closes or `options.signal` aborts. Synchronous throws or
	 * rejected promises from `setup` automatically fail the stream.
	 */
	static fromSink<T>(
		setup: StreamSinkSetup<T>,
		options?: {
			overflow?: OverflowPolicy;
			capacity?: number;
			signal?: AbortSignal;
		},
	): Stream<T> {
		const [stream, sink] = Stream.channel<T>(options);
		const extSignal = options?.signal;
		let cleanup: StreamCleanup | null = null;
		let cleanedUp = false;
		const runCleanup = () => {
			if (cleanedUp) {
				return;
			}
			cleanedUp = true;
			extSignal?.removeEventListener('abort', onAbort);
			sink.signal.removeEventListener('abort', onAbort);
			const fn = cleanup;
			cleanup = null;
			fn?.();
		};
		const onAbort = () => {
			runCleanup();
		};
		if (extSignal !== undefined) {
			if (extSignal.aborted) {
				runCleanup();
				sink.end();
				return stream;
			}
			extSignal.addEventListener('abort', onAbort, { once: true });
		}
		if (sink.signal.aborted) {
			runCleanup();
			return stream;
		}
		sink.signal.addEventListener('abort', onAbort, { once: true });

		const attachCleanup = (fn: void | StreamCleanup) => {
			if (typeof fn !== 'function') {
				return;
			}
			if (cleanedUp || sink.signal.aborted || extSignal?.aborted) {
				cleanedUp = true;
				fn();
			} else {
				cleanup = fn;
			}
		};

		try {
			const res = setup(sink, sink.signal);
			if (
				res !== null &&
				typeof res === 'object' &&
				'then' in res &&
				typeof res.then === 'function'
			) {
				Promise.resolve(res).then(
					(fn) => attachCleanup(fn),
					(err) => {
						runCleanup();
						sink.fail(err);
					},
				);
			} else {
				attachCleanup(res as void | StreamCleanup);
			}
		} catch (err) {
			runCleanup();
			sink.fail(err);
		}
		return stream;
	}

	static keyedChannel<K, T>(
		options?: { maxKeys?: number },
	): [Stream<T>, KeyedStreamSink<K, T>] {
		const max = options?.maxKeys ?? DEFAULT_COMPACT_MAX;
		const buf = new StreamBuffer<T>(
			{ kind: 'compact', max },
			true,
			DEFAULT_STREAM_WINDOW,
			null,
		);
		return [
			new Stream<T>({ kind: 'local', buf }),
			new KeyedStreamSink<K, T>(buf),
		];
	}

	static empty<T>(): Stream<T> {
		const [stream, sink] = Stream.channel<T>();
		sink.end();
		return stream;
	}

	static failed<T>(error: unknown): Stream<T> {
		const [stream, sink] = Stream.channel<T>();
		sink.fail(error);
		return stream;
	}

	static __fromHandle<T>(
		handle: CapHandle,
		decode: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		options?: StreamOptions,
	): Stream<T> {
		return new Stream<T>({
			kind: 'lazy_cap',
			handle,
			decode,
			errorDecoders,
			options,
		});
	}

	static __fromActiveCap<T>(
		handle: CapHandle,
		window: number,
		decode: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		options?: StreamOptions,
		onDispose?: () => void,
	): Stream<T> {
		const effectiveWindow = Math.max(1, options?.window ?? window);
		const active = new ActiveCapStream<T>(
			handle,
			effectiveWindow,
			decode,
			errorDecoders,
			true,
			options?.signal,
			onDispose,
		);
		return new Stream<T>({ kind: 'active_cap', active });
	}

	__withDefaultOverflow(policy: OverflowPolicy): this {
		if (this.#state.kind === 'local') {
			this.#state.buf.setDefaultOverflow(policy);
		}
		return this;
	}

	__withCursorEncoder(
		encoder: (cursor: unknown, output: Output) => void,
	): this {
		if (this.#state.kind === 'local') {
			this.#state.buf.setCursorEncoder(encoder);
		}
		return this;
	}

	__linkAbort(ctrl: AbortController): void {
		if (this.#state.kind === 'local') {
			this.#state.buf.linkAbort(ctrl);
		}
	}

	__intoServerHandle(
		encodeItem: (item: unknown, output: EncodeOutput) => void,
		errorEncoders: ReadonlyMap<number, ErrorEncoder> = EMPTY_ENCODERS,
	): CapHandle {
		if (this.#state.kind === 'local') {
			const buf = this.#state.buf;
			buf.markExported();
			if (this.#state.handle === undefined) {
				const server = new StreamCapServer(
					buf as StreamBuffer<unknown>,
					encodeItem,
					errorEncoders,
				);
				this.#state.handle = CapHandle.local(server, server);
			}
			return this.#state.handle;
		}
		if (this.#state.kind === 'lazy_cap') {
			return this.#state.handle;
		}
		return this.#state.active.handle;
	}

	__handle(): CapHandle {
		if (this.#state.kind === 'local' && this.#state.handle !== undefined) {
			return this.#state.handle;
		}
		if (this.#state.kind === 'lazy_cap') {
			return this.#state.handle;
		}
		if (this.#state.kind === 'active_cap') {
			return this.#state.active.handle;
		}
		throw new RpcError(
			'protocol',
			'Stream.__handle() is only valid on capability-backed streams',
		);
	}

	#activateIfLazy(): void {
		if (this.#state.kind !== 'lazy_cap') {
			return;
		}
		const { handle, decode, errorDecoders, options } = this.#state;
		const window = Math.max(1, options?.window ?? DEFAULT_STREAM_WINDOW);
		const active = new ActiveCapStream<T>(
			handle,
			window,
			decode,
			errorDecoders,
			false,
			options?.signal,
		);
		this.#state = { kind: 'active_cap', active };
	}

	async __nextEvent(): Promise<StreamNextEvent<T>> {
		if (this.#peeked !== null) {
			const ev = this.#peeked;
			this.#peeked = null;
			return ev;
		}
		if (this.#done) {
			return { kind: 'end' };
		}
		this.#activateIfLazy();
		const state = this.#state;
		if (state.kind === 'local') {
			const poll = await state.buf.pullNext();
			switch (poll.kind) {
				case 'item':
					return { kind: 'item', value: poll.value as T };
				case 'checkpoint':
					return { kind: 'checkpoint', cursor: poll.cursor };
				case 'end':
					this.#done = true;
					return { kind: 'end' };
				case 'lagged':
					this.#done = true;
					return { kind: 'lagged' };
				case 'error':
					this.#done = true;
					if (
						poll.error instanceof RpcError &&
						poll.error.code === 'disconnected'
					) {
						return { kind: 'disconnected' };
					}
					if (poll.error instanceof RpcError && poll.error.code === 'lagged') {
						return { kind: 'lagged' };
					}
					return { kind: 'error', error: poll.error };
			}
		}
		if (state.kind === 'active_cap') {
			const ev = await state.active.nextEvent();
			if (
				ev.kind === 'end' ||
				ev.kind === 'disconnected' ||
				ev.kind === 'lagged' ||
				ev.kind === 'error'
			) {
				this.#done = true;
			}
			return ev;
		}
		return { kind: 'end' };
	}

	ready(): Promise<void> {
		if (this.#readyPromise !== null) {
			return this.#readyPromise;
		}
		this.#readyPromise = (async () => {
			if (this.#peeked !== null) {
				if (this.#peeked.kind === 'error') throw this.#peeked.error;
				if (this.#peeked.kind === 'disconnected') {
					throw new RpcError('disconnected', 'peer disconnected');
				}
				if (this.#peeked.kind === 'lagged') {
					throw new RpcError('lagged', 'stream lagged');
				}
				return;
			}
			const ev = await this.__nextEvent();
			switch (ev.kind) {
				case 'checkpoint':
					return;
				case 'item':
				case 'end':
					this.#peeked = ev;
					return;
				case 'disconnected':
					throw new RpcError('disconnected', 'peer disconnected');
				case 'lagged':
					throw new RpcError('lagged', 'stream lagged');
				case 'error':
					throw ev.error;
			}
		})();
		return this.#readyPromise;
	}

	async next(): Promise<IteratorResult<T, void>> {
		while (true) {
			const ev = await this.__nextEvent();
			switch (ev.kind) {
				case 'checkpoint':
					continue;
				case 'item':
					return { value: ev.value, done: false };
				case 'end':
					return { value: undefined, done: true };
				case 'disconnected':
					throw new RpcError('disconnected', 'peer disconnected');
				case 'lagged':
					throw new RpcError('lagged', 'stream lagged');
				case 'error':
					throw ev.error;
			}
		}
	}

	[Symbol.asyncIterator](): AsyncIterableIterator<T> {
		if (this.#started) {
			throw new RpcError('protocol', 'Stream can only be iterated once');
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

	toReadableByteStream(this: Stream<Uint8Array>): ReadableStream<Uint8Array> {
		const iter = this[Symbol.asyncIterator]();
		return new ReadableStream<Uint8Array>({
			type: 'bytes',
			async pull(controller) {
				try {
					const step = await iter.next();
					if (step.done) {
						controller.close();
						return;
					}
					const toEnqueue = (v: Uint8Array): Uint8Array<ArrayBuffer> =>
						v.buffer instanceof ArrayBuffer
							? (v as Uint8Array<ArrayBuffer>)
							: new Uint8Array(v);
					if (step.value.byteLength > 0) {
						controller.enqueue(toEnqueue(step.value));
					} else {
						const nextStep = await iter.next();
						if (nextStep.done) {
							controller.close();
						} else {
							controller.enqueue(toEnqueue(nextStep.value));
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
		const state = this.#state;
		if (state.kind === 'local') {
			if (!state.buf.exported) {
				state.buf.closeConsumer();
			}
		} else if (state.kind === 'lazy_cap') {
			state.handle.dispose();
		} else {
			state.active.cancel();
		}
	}

	[Symbol.dispose](): void {
		this.cancel();
	}
}

export function serialize<T>(
	stream: Stream<T>,
	output: EncodeOutput,
	encode: (value: T, output: Output) => void,
): void {
	if (output.capHost === null) {
		throw new PdsError(
			'InvalidValue',
			'a Stream can only be serialized inside a bifrostlink message',
		);
	}
	const handle = stream.__intoServerHandle(
		(item, out) => encode(item as T, out),
		EMPTY_ENCODERS,
	);
	serializeCap(handle, output);
}

export function deserialize<T>(
	input: DecodeInput,
	decode: (input: DecodeInput) => T,
): Stream<T> {
	const handle = deserializeCap(input);
	return Stream.__fromHandle(handle, decode);
}

export function size_of<T>(_stream: Stream<T>): number {
	return 1 + 5;
}
