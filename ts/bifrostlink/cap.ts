import { type Input, Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import {
	BifrostError,
	type ErrorDecoder,
	type ErrorEncoder,
	RpcError,
} from './error.ts';
import * as CapRef from './generated/CapRef.ts';
import * as internal from './internal.ts';
import type { CallTarget } from './internal.ts';
import type { Key } from './key.ts';
import { log } from './log.ts';
import {
	DEFAULT_STREAM_WINDOW,
	OutputStream,
	type OutputStreamEvent,
	type StreamOptions,
} from './output_stream.ts';
import type { PipeHost } from './pipe/host.ts';
import {
	type CapDecodeHost,
	type CapEncodeHost,
	type Cleanup,
	decodeCapHost,
	encodeCapHost,
	type Parked,
	type Pump,
	pushAfterSend,
	pushEncodeRollback,
	withDecode,
	withEncode,
} from './resource.ts';
import { AsyncQueue } from './stream.ts';

export type Encoded = {
	body: Uint8Array;
	parked: Parked;
	pumps: Pump[];
	afterSend?: Cleanup[];
	promiseCaps?: Array<[number[], CapHandle]>;
	localCaps?: CapHandle[];
};

export type CapMethodFlags =
	| { kind: 'request'; cancel: boolean }
	| { kind: 'stream' }
	| { kind: 'notification'; blocking: boolean }
	| { kind: 'proxy' };

export interface DynCall {
	readonly body: Uint8Array;
	decode<T>(deserialize: (input: Input) => T): T;
	encode(serialize: (output: Output) => void): Encoded;
	encodePromise(
		serialize: (output: Output) => void,
		collect: (resolve: (path: number[], handle: CapHandle) => void) => void,
	): Encoded;
}

export interface DynCapServer {
	readonly interfaceId: number;
	readonly interfaceName: string;
	methodFlags(id: number): CapMethodFlags | undefined;
	errorEncoders(id: number): ReadonlyMap<number, ErrorEncoder>;
	dispatchRequest(
		id: number,
		call: DynCall,
		signal: AbortSignal,
	): Promise<Encoded>;
	dispatchStream(
		id: number,
		call: DynCall,
		signal: AbortSignal,
	): {
		items: AsyncIterable<unknown>;
		encodeItem: (item: unknown, output: Output) => void;
		errorEncoders: ReadonlyMap<number, ErrorEncoder>;
	};
	dispatchNotification(id: number, call: DynCall): Promise<void>;
	onRelease?(): void;
}

export class RawThrownError extends Error {
	override name = 'RawThrownError';

	constructor(
		readonly errorId: number,
		readonly errorName: string,
		readonly remoteMessage: string,
		readonly body: Uint8Array,
	) {
		super(remoteMessage);
	}
}

export interface CapPeer {
	readonly rpcId: number;
	readonly peerKey: Key;
	readonly peerBytes: Uint8Array;
	releaseCap(id: number, count: number): void;
	finishPromise(rid: number): void;
	requestOnTarget<T>(
		target: CallTarget,
		method: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
		afterDeliver?: () => void,
	): Promise<T>;
	requestPipelinedOnTarget<T>(
		target: CallTarget,
		method: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		extractCaps: (
			value: T,
			resolve: (path: number[], handle: CapHandle) => void,
		) => void,
		signal?: AbortSignal,
		afterDeliver?: () => void,
	): CapPromise<T>;
	requestStreamOnTarget<T>(
		target: CallTarget,
		method: number,
		window: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: StreamOptions,
		afterDeliver?: () => void,
	): OutputStream<T>;
	notifyOnTarget(
		target: CallTarget,
		method: number,
		serialize: (output: Output) => void,
		afterDeliver?: () => void,
	): void;
	proxyRequestRaw(
		target: CallTarget,
		method: number,
		body: Uint8Array,
		trackPromise: boolean,
		signal?: AbortSignal,
		afterDeliver?: () => void,
	): Promise<Uint8Array>;
	proxyStreamRaw(
		target: CallTarget,
		method: number,
		body: Uint8Array,
		window: number,
		signal?: AbortSignal,
		afterDeliver?: () => void,
	): AsyncIterable<Uint8Array>;
	proxyNotifyRaw(
		target: CallTarget,
		method: number,
		body: Uint8Array,
		afterDeliver?: () => void,
	): void;
}

export type CapPath = readonly number[] | Uint32Array;

export function pathKey(path: CapPath): string {
	return path.join('.');
}

type AnchorState =
	| { kind: 'pending' }
	| { kind: 'resolved'; caps: Map<string, CapHandle> }
	| { kind: 'failed'; reason: string };

export class PromiseAnchor {
	readonly peer: CapPeer | null;
	readonly rid: number;
	#state: AnchorState = { kind: 'pending' };
	#pendingSends = 0;
	#finished = false;
	#disposed = false;
	#onPipelined: (() => void) | null;
	#waiters: Array<() => void> = [];

	constructor(
		peer: CapPeer | null,
		rid: number,
		onPipelined: (() => void) | null = null,
	) {
		this.peer = peer;
		this.rid = rid;
		this.#onPipelined = onPipelined;
	}

	markPipelined(): void {
		const cb = this.#onPipelined;
		if (cb !== null) {
			this.#onPipelined = null;
			cb();
		}
	}

	resolvedAt(
		path: readonly number[],
	):
		| { kind: 'pending' }
		| { kind: 'resolved'; handle: CapHandle }
		| { kind: 'failed'; reason: string } {
		if (this.#state.kind === 'pending') {
			return { kind: 'pending' };
		}
		if (this.#state.kind === 'failed') {
			return { kind: 'failed', reason: this.#state.reason };
		}
		const handle = this.#state.caps.get(pathKey(path));
		if (handle === undefined) {
			return {
				kind: 'failed',
				reason: 'missing capability at promise path',
			};
		}
		return { kind: 'resolved', handle };
	}

	acquireSendToken(): () => void {
		this.#pendingSends++;
		let done = false;
		return () => {
			if (done) {
				return;
			}
			done = true;
			this.#pendingSends--;
			this.#maybeFinish();
		};
	}

	resolve(caps: Map<string, CapHandle>): void {
		if (this.#state.kind !== 'pending') {
			return;
		}
		if (this.#disposed) {
			for (const handle of caps.values()) {
				handle.dispose();
			}
			this.#state = { kind: 'failed', reason: 'promise disposed' };
		} else {
			this.#state = { kind: 'resolved', caps };
		}
		this.#wakeAll();
		this.#maybeFinish();
	}

	fail(reason: string): void {
		if (this.#state.kind !== 'pending') {
			return;
		}
		this.#state = { kind: 'failed', reason };
		this.#wakeAll();
		this.#maybeFinish();
	}

	dispose(): void {
		if (this.#disposed) {
			return;
		}
		this.#disposed = true;
		if (this.#state.kind === 'resolved') {
			const caps = this.#state.caps;
			this.#state = { kind: 'failed', reason: 'promise disposed' };
			for (const handle of caps.values()) {
				handle.dispose();
			}
		}
		this.#maybeFinish();
	}

	async waitForPath(path: readonly number[]): Promise<CapHandle> {
		while (this.#state.kind === 'pending') {
			await new Promise<void>((resolve) => this.#waiters.push(resolve));
		}
		const res = this.resolvedAt(path);
		if (res.kind === 'resolved') {
			return res.handle;
		}
		throw new RpcError(
			'broken_promise',
			res.kind === 'failed' ? res.reason : 'promise failed',
		);
	}

	#wakeAll(): void {
		const waiters = this.#waiters;
		this.#waiters = [];
		for (const w of waiters) {
			w();
		}
	}

	#maybeFinish(): void {
		if (
			this.#finished || this.#state.kind === 'pending' ||
			this.#pendingSends > 0
		) {
			return;
		}
		this.#finished = true;
		if (this.peer !== null) {
			this.peer.finishPromise(this.rid);
		}
	}
}

export class CapPromise<T> implements Promise<T>, Disposable {
	readonly [Symbol.toStringTag] = 'CapPromise';
	readonly #promise: Promise<T>;
	readonly #anchor: PromiseAnchor;
	#awaited = false;
	#rejectionHandled = false;

	constructor(
		promise: Promise<T>,
		anchor: PromiseAnchor,
	) {
		this.#promise = promise;
		this.#anchor = anchor;
	}

	static __create<T>(
		peer: CapPeer | null,
		rid: number,
		executor: (anchor: PromiseAnchor) => Promise<T>,
	): CapPromise<T> {
		let ref: CapPromise<T> | null = null;
		const anchor = new PromiseAnchor(peer, rid, () => {
			if (ref !== null) {
				ref.#suppressUnhandledRejection();
			}
		});
		const promise = executor(anchor);
		const cp = new CapPromise<T>(promise, anchor);
		ref = cp;
		return cp;
	}

	static failed<T>(error: Error): CapPromise<T> {
		const anchor = new PromiseAnchor(null, 0);
		anchor.fail(error.message);
		const promise = Promise.reject(error);
		return new CapPromise<T>(promise, anchor);
	}

	#suppressUnhandledRejection(): void {
		if (!this.#rejectionHandled) {
			this.#rejectionHandled = true;
			this.#promise.catch(() => {});
		}
	}

	__capAt(path: number[]): CapHandle {
		return CapHandle.__promised(this.#anchor, path);
	}

	then<TResult1 = T, TResult2 = never>(
		onfulfilled?:
			| ((value: T) => TResult1 | PromiseLike<TResult1>)
			| null,
		onrejected?:
			| ((reason: unknown) => TResult2 | PromiseLike<TResult2>)
			| null,
	): Promise<TResult1 | TResult2> {
		this.#awaited = true;
		return this.#promise.then(onfulfilled, onrejected);
	}

	catch<TResult = never>(
		onrejected?:
			| ((reason: unknown) => TResult | PromiseLike<TResult>)
			| null,
	): Promise<T | TResult> {
		this.#awaited = true;
		return this.#promise.catch(onrejected);
	}

	finally(onfinally?: (() => void) | null): Promise<T> {
		this.#awaited = true;
		return this.#promise.finally(onfinally);
	}

	dispose(): void {
		if (!this.#awaited) {
			this.#suppressUnhandledRejection();
			this.#anchor.dispose();
		}
	}

	[Symbol.dispose](): void {
		this.dispose();
	}
}

type IncomingPromiseInner =
	| { kind: 'pending' }
	| { kind: 'resolved'; handle: CapHandle }
	| { kind: 'failed'; reason: string };

export class IncomingPromiseState {
	#state: IncomingPromiseInner = { kind: 'pending' };
	#waiters: Array<() => void> = [];

	resolve(handle: CapHandle): void {
		if (this.#state.kind !== 'pending') {
			handle.dispose();
			return;
		}
		this.#state = { kind: 'resolved', handle };
		this.#wake();
	}

	fail(reason: string): void {
		if (this.#state.kind !== 'pending') {
			return;
		}
		this.#state = { kind: 'failed', reason };
		this.#wake();
	}

	tryResolved(): CapHandle | null {
		return this.#state.kind === 'resolved' ? this.#state.handle : null;
	}

	async wait(): Promise<CapHandle> {
		while (this.#state.kind === 'pending') {
			await new Promise<void>((resolve) => this.#waiters.push(resolve));
		}
		if (this.#state.kind === 'resolved') {
			return this.#state.handle;
		}
		throw new RpcError('broken_promise', this.#state.reason);
	}

	#wake(): void {
		const waiters = this.#waiters;
		this.#waiters = [];
		for (const w of waiters) {
			w();
		}
	}
}

type RemoteCapRef = {
	readonly peer: CapPeer;
	readonly id: number;
	refCount: number;
};

type RemoteHeld = {
	ref: RemoteCapRef;
	disposed: boolean;
};

const capFinalizer = new FinalizationRegistry<RemoteHeld>((held) => {
	if (!held.disposed) {
		held.disposed = true;
		releaseRemoteRef(held.ref);
	}
});

function releaseRemoteRef(ref: RemoteCapRef): void {
	if (ref.refCount <= 0) {
		return;
	}
	ref.refCount--;
	if (ref.refCount === 0) {
		ref.peer.releaseCap(ref.id, 1);
	}
}

const EMPTY = new Uint8Array(0);

const LOCAL_PIPE_HOST: PipeHost = {
	connect: () => null,
	report: () => {},
	join: () =>
		Promise.reject(new Error('pipes cannot be joined in local cap dispatch')),
	leave: () => {},
	sent: () => {},
};

function localEncode(
	serialize: (output: Output) => void,
): { body: Uint8Array; localCaps: CapHandle[] } {
	const localCaps: CapHandle[] = [];
	const capHost: CapEncodeHost = {
		rpcId: 0,
		peerKey: '',
		exportCap: () => {
			throw new PdsError('InvalidValue', 'unexpected exportCap in local mode');
		},
		localCaps,
	};
	const { result } = withEncode(
		EMPTY,
		() => {
			const output = new Output();
			serialize(output);
			return output.into_inner();
		},
		null,
		capHost,
	);
	return { body: result, localCaps };
}

function localDecode<T>(
	body: Uint8Array,
	localCaps: CapHandle[],
	deserialize: (input: Input) => T,
): T {
	const capHost: CapDecodeHost = {
		adoptSenderHosted: () => CapHandle.__broken('unexpected sender_hosted'),
		resolveReceiverHosted: () =>
			CapHandle.__broken('unexpected receiver_hosted'),
		resolveIncomingPromise: () =>
			CapHandle.__broken('unexpected incoming_promise'),
		localCaps,
	};
	return withDecode(
		() => () => {},
		LOCAL_PIPE_HOST,
		() => internal.decodeBody(body, deserialize),
		capHost,
	);
}

function makeLocalDynCall(
	body: Uint8Array,
	localCaps: CapHandle[],
): DynCall {
	return {
		body,
		decode<T>(deserialize: (input: Input) => T): T {
			return localDecode(body, localCaps, deserialize);
		},
		encode(serialize: (output: Output) => void): Encoded {
			const res = localEncode(serialize);
			return {
				body: res.body,
				parked: [],
				pumps: [],
				localCaps: res.localCaps,
			};
		},
		encodePromise(
			serialize: (output: Output) => void,
			collect: (resolve: (path: number[], handle: CapHandle) => void) => void,
		): Encoded {
			const promiseCaps: Array<[number[], CapHandle]> = [];
			collect((path, handle) => {
				promiseCaps.push([path, handle.retain()]);
			});
			const res = localEncode(serialize);
			return {
				body: res.body,
				parked: [],
				pumps: [],
				promiseCaps,
				localCaps: res.localCaps,
			};
		},
	};
}

function mapLocalError(
	err: unknown,
	errorDecoders: ReadonlyMap<number, ErrorDecoder>,
	errorEncoders: ReadonlyMap<number, ErrorEncoder>,
): Error {
	if (err instanceof BifrostError) {
		if (
			errorEncoders.has(err.errorId) && errorDecoders.has(err.errorId)
		) {
			return err;
		}
		if (errorEncoders.has(err.errorId)) {
			const out = new Output();
			errorEncoders.get(err.errorId)!(err.data, out);
			return new RpcError(
				'unknown_error',
				`unknown remote error ${err.errorName}: ${err.message}`,
				{
					errorId: err.errorId,
					errorName: err.errorName,
					remoteMessage: err.message,
					body: out.into_inner(),
				},
			);
		}
	}
	if (err instanceof RawThrownError) {
		const decoder = errorDecoders.get(err.errorId);
		if (decoder !== undefined) {
			try {
				return internal.decodeBody(err.body, decoder);
			} catch (e) {
				return new RpcError(
					'malformed_error',
					`malformed remote error ${err.errorName}: ${err.remoteMessage}`,
					{
						errorId: err.errorId,
						errorName: err.errorName,
						remoteMessage: err.remoteMessage,
						cause: e,
					},
				);
			}
		}
		return new RpcError(
			'unknown_error',
			`unknown remote error ${err.errorName}: ${err.remoteMessage}`,
			{
				errorId: err.errorId,
				errorName: err.errorName,
				remoteMessage: err.remoteMessage,
				body: err.body,
			},
		);
	}
	if (err instanceof RpcError) {
		return err;
	}
	return new RpcError(
		'internal',
		err instanceof Error ? err.message : String(err),
		{ cause: err },
	);
}

type CapHandleState =
	| { kind: 'local'; server: DynCapServer; raw: unknown }
	| { kind: 'remote'; held: RemoteHeld }
	| { kind: 'promised'; anchor: PromiseAnchor; path: number[] }
	| { kind: 'incoming_promise'; state: IncomingPromiseState }
	| { kind: 'broken'; reason: string };

export class CapHandle {
	readonly #state: CapHandleState;

	private constructor(state: CapHandleState) {
		this.#state = state;
		if (state.kind === 'remote') {
			capFinalizer.register(this, state.held, this);
		}
	}

	static local(server: DynCapServer, raw: unknown): CapHandle {
		return new CapHandle({ kind: 'local', server, raw });
	}

	static __remote(peer: CapPeer, id: number): CapHandle {
		const ref: RemoteCapRef = { peer, id, refCount: 1 };
		return new CapHandle({ kind: 'remote', held: { ref, disposed: false } });
	}

	static __promised(anchor: PromiseAnchor, path: number[]): CapHandle {
		return new CapHandle({ kind: 'promised', anchor, path });
	}

	static __incomingPromise(state: IncomingPromiseState): CapHandle {
		return new CapHandle({ kind: 'incoming_promise', state });
	}

	static __broken(reason: string): CapHandle {
		return new CapHandle({ kind: 'broken', reason });
	}

	retain(): CapHandle {
		if (this.#state.kind === 'remote') {
			const { held } = this.#state;
			if (held.disposed) {
				return CapHandle.__broken('capability already disposed');
			}
			held.ref.refCount++;
			return new CapHandle({
				kind: 'remote',
				held: { ref: held.ref, disposed: false },
			});
		}
		return this;
	}

	dispose(): void {
		if (this.#state.kind === 'remote') {
			const { held } = this.#state;
			if (!held.disposed) {
				held.disposed = true;
				capFinalizer.unregister(this);
				releaseRemoteRef(held.ref);
			}
		}
	}

	asLocal<S>(): S | undefined {
		switch (this.#state.kind) {
			case 'local':
				return this.#state.raw as S;
			case 'promised': {
				const res = this.#state.anchor.resolvedAt(this.#state.path);
				return res.kind === 'resolved' ? res.handle.asLocal<S>() : undefined;
			}
			case 'incoming_promise': {
				const resolved = this.#state.state.tryResolved();
				return resolved !== null ? resolved.asLocal<S>() : undefined;
			}
			case 'remote':
			case 'broken':
				return undefined;
		}
	}

	__inspect(): CapHandleState {
		return this.#state;
	}

	request<T>(
		method: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
	): Promise<T> {
		if (signal?.aborted) {
			return Promise.reject(signal.reason);
		}
		switch (this.#state.kind) {
			case 'local':
				return this.#localRequest(
					this.#state.server,
					method,
					serialize,
					deserialize,
					errorDecoders,
					signal,
				);
			case 'remote': {
				const { ref } = this.#state.held;
				return ref.peer.requestOnTarget(
					{ kind: 'cap', value: ref.id },
					method,
					serialize,
					deserialize,
					errorDecoders,
					signal,
				);
			}
			case 'promised': {
				const { anchor, path } = this.#state;
				const state = anchor.resolvedAt(path);
				if (state.kind === 'resolved') {
					return state.handle.request(
						method,
						serialize,
						deserialize,
						errorDecoders,
						signal,
					);
				}
				if (state.kind === 'failed') {
					return Promise.reject(new RpcError('broken_promise', state.reason));
				}
				anchor.markPipelined();
				if (anchor.peer !== null) {
					const release = anchor.acquireSendToken();
					return anchor.peer.requestOnTarget(
						{
							kind: 'promise',
							value: {
								rid: BigInt(anchor.rid),
								path: new Uint32Array(path),
							},
						},
						method,
						serialize,
						deserialize,
						errorDecoders,
						signal,
						release,
					);
				}
				return anchor.waitForPath(path).then((h) =>
					h.request(method, serialize, deserialize, errorDecoders, signal)
				);
			}
			case 'incoming_promise':
				return this.#state.state.wait().then((h) =>
					h.request(method, serialize, deserialize, errorDecoders, signal)
				);
			case 'broken':
				return Promise.reject(
					new RpcError('broken_promise', this.#state.reason),
				);
		}
	}

	requestPipelined<T>(
		method: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		extractCaps: (
			value: T,
			resolve: (path: number[], handle: CapHandle) => void,
		) => void,
		signal?: AbortSignal,
	): CapPromise<T> {
		if (signal?.aborted) {
			const err = signal.reason instanceof Error
				? signal.reason
				: new RpcError('cancelled', String(signal.reason ?? 'cancelled'));
			return CapPromise.failed(err);
		}
		switch (this.#state.kind) {
			case 'local': {
				const server = this.#state.server;
				return CapPromise.__create(null, 0, async (anchor) => {
					try {
						const value = await this.#localRequest(
							server,
							method,
							serialize,
							deserialize,
							errorDecoders,
							signal,
						);
						const caps = new Map<string, CapHandle>();
						extractCaps(value, (p, h) => {
							caps.set(pathKey(p), h);
						});
						anchor.resolve(caps);
						return value;
					} catch (e) {
						anchor.fail(e instanceof Error ? e.message : String(e));
						throw e;
					}
				});
			}
			case 'remote': {
				const { ref } = this.#state.held;
				return ref.peer.requestPipelinedOnTarget(
					{ kind: 'cap', value: ref.id },
					method,
					serialize,
					deserialize,
					errorDecoders,
					extractCaps,
					signal,
				);
			}
			case 'promised': {
				const { anchor, path } = this.#state;
				const state = anchor.resolvedAt(path);
				if (state.kind === 'resolved') {
					return state.handle.requestPipelined(
						method,
						serialize,
						deserialize,
						errorDecoders,
						extractCaps,
						signal,
					);
				}
				if (state.kind === 'failed') {
					return CapPromise.failed(
						new RpcError('broken_promise', state.reason),
					);
				}
				anchor.markPipelined();
				if (anchor.peer !== null) {
					const release = anchor.acquireSendToken();
					return anchor.peer.requestPipelinedOnTarget(
						{
							kind: 'promise',
							value: {
								rid: BigInt(anchor.rid),
								path: new Uint32Array(path),
							},
						},
						method,
						serialize,
						deserialize,
						errorDecoders,
						extractCaps,
						signal,
						release,
					);
				}
				return CapPromise.__create(null, 0, async (childAnchor) => {
					try {
						const resolved = await anchor.waitForPath(path);
						const value = await resolved.requestPipelined(
							method,
							serialize,
							deserialize,
							errorDecoders,
							extractCaps,
							signal,
						);
						const caps = new Map<string, CapHandle>();
						extractCaps(value, (p, h) => {
							caps.set(pathKey(p), h);
						});
						childAnchor.resolve(caps);
						return value;
					} catch (e) {
						childAnchor.fail(e instanceof Error ? e.message : String(e));
						throw e;
					}
				});
			}
			case 'incoming_promise': {
				const incoming = this.#state.state;
				return CapPromise.__create(null, 0, async (childAnchor) => {
					try {
						const resolved = await incoming.wait();
						const value = await resolved.requestPipelined(
							method,
							serialize,
							deserialize,
							errorDecoders,
							extractCaps,
							signal,
						);
						const caps = new Map<string, CapHandle>();
						extractCaps(value, (p, h) => {
							caps.set(pathKey(p), h);
						});
						childAnchor.resolve(caps);
						return value;
					} catch (e) {
						childAnchor.fail(e instanceof Error ? e.message : String(e));
						throw e;
					}
				});
			}
			case 'broken':
				return CapPromise.failed(
					new RpcError('broken_promise', this.#state.reason),
				);
		}
	}

	requestStream<T>(
		method: number,
		window: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: StreamOptions,
	): OutputStream<T> {
		const signal = options?.signal;
		if (signal?.aborted) {
			return OutputStream.failed(
				signal.reason instanceof Error
					? signal.reason
					: new RpcError('cancelled', String(signal.reason ?? 'cancelled')),
			);
		}
		switch (this.#state.kind) {
			case 'local':
				return this.#localStream(
					this.#state.server,
					method,
					options?.window ?? window,
					serialize,
					deserialize,
					errorDecoders,
					signal,
				);
			case 'remote': {
				const { ref } = this.#state.held;
				return ref.peer.requestStreamOnTarget(
					{ kind: 'cap', value: ref.id },
					method,
					window,
					serialize,
					deserialize,
					errorDecoders,
					options,
				);
			}
			case 'promised': {
				const { anchor, path } = this.#state;
				const state = anchor.resolvedAt(path);
				if (state.kind === 'resolved') {
					return state.handle.requestStream(
						method,
						window,
						serialize,
						deserialize,
						errorDecoders,
						options,
					);
				}
				if (state.kind === 'failed') {
					return OutputStream.failed(
						new RpcError('broken_promise', state.reason),
					);
				}
				anchor.markPipelined();
				if (anchor.peer !== null) {
					const release = anchor.acquireSendToken();
					return anchor.peer.requestStreamOnTarget(
						{
							kind: 'promise',
							value: {
								rid: BigInt(anchor.rid),
								path: new Uint32Array(path),
							},
						},
						method,
						window,
						serialize,
						deserialize,
						errorDecoders,
						options,
						release,
					);
				}
				return this.#deferredStream(
					() => anchor.waitForPath(path),
					method,
					window,
					serialize,
					deserialize,
					errorDecoders,
					options,
				);
			}
			case 'incoming_promise': {
				const incoming = this.#state.state;
				return this.#deferredStream(
					() => incoming.wait(),
					method,
					window,
					serialize,
					deserialize,
					errorDecoders,
					options,
				);
			}
			case 'broken':
				return OutputStream.failed(
					new RpcError('broken_promise', this.#state.reason),
				);
		}
	}

	notify(method: number, serialize: (output: Output) => void): void {
		switch (this.#state.kind) {
			case 'local': {
				const server = this.#state.server;
				const flags = server.methodFlags(method);
				if (flags === undefined) {
					return;
				}
				const req = localEncode(serialize);
				const call = makeLocalDynCall(req.body, req.localCaps);
				Promise.resolve(server.dispatchNotification(method, call)).catch(
					(e) => {
						log.warn(
							`local capability notification ${server.interfaceName}/${method} failed`,
							e,
						);
					},
				);
				return;
			}
			case 'remote': {
				const { ref } = this.#state.held;
				ref.peer.notifyOnTarget(
					{ kind: 'cap', value: ref.id },
					method,
					serialize,
				);
				return;
			}
			case 'promised': {
				const { anchor, path } = this.#state;
				const state = anchor.resolvedAt(path);
				if (state.kind === 'resolved') {
					state.handle.notify(method, serialize);
					return;
				}
				if (state.kind === 'failed') {
					return;
				}
				anchor.markPipelined();
				if (anchor.peer !== null) {
					const release = anchor.acquireSendToken();
					anchor.peer.notifyOnTarget(
						{
							kind: 'promise',
							value: {
								rid: BigInt(anchor.rid),
								path: new Uint32Array(path),
							},
						},
						method,
						serialize,
						release,
					);
					return;
				}
				anchor.waitForPath(path).then((h) => h.notify(method, serialize))
					.catch(() => {});
				return;
			}
			case 'incoming_promise':
				this.#state.state.wait().then((h) => h.notify(method, serialize))
					.catch(() => {});
				return;
			case 'broken':
				return;
		}
	}

	async #localRequest<T>(
		server: DynCapServer,
		method: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
	): Promise<T> {
		const flags = server.methodFlags(method);
		if (flags === undefined) {
			throw new RpcError('unknown_method', 'unknown method');
		}
		if (flags.kind !== 'request' && flags.kind !== 'proxy') {
			throw new RpcError('protocol', 'method is not a unary request');
		}
		let req: { body: Uint8Array; localCaps: CapHandle[] };
		try {
			req = localEncode(serialize);
		} catch (e) {
			throw new RpcError(
				'encode',
				e instanceof Error ? e.message : String(e),
				{ cause: e },
			);
		}
		const call = makeLocalDynCall(req.body, req.localCaps);
		const controller = new AbortController();
		const onAbort = () => controller.abort(signal?.reason);
		signal?.addEventListener('abort', onAbort, { once: true });
		try {
			const encoded = await server.dispatchRequest(
				method,
				call,
				controller.signal,
			);
			if (encoded.promiseCaps !== undefined) {
				for (const [, h] of encoded.promiseCaps) {
					h.dispose();
				}
			}
			try {
				return localDecode(
					encoded.body,
					encoded.localCaps ?? [],
					deserialize,
				);
			} catch (e) {
				throw new RpcError(
					'decode',
					e instanceof Error ? e.message : String(e),
					{ cause: e },
				);
			}
		} catch (e) {
			if (signal?.aborted) {
				throw signal.reason;
			}
			throw mapLocalError(e, errorDecoders, server.errorEncoders(method));
		} finally {
			signal?.removeEventListener('abort', onAbort);
		}
	}

	#localStream<T>(
		server: DynCapServer,
		method: number,
		window: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
	): OutputStream<T> {
		const flags = server.methodFlags(method);
		if (flags === undefined) {
			return OutputStream.failed(
				new RpcError('unknown_method', 'unknown method'),
			);
		}
		if (flags.kind !== 'stream' && flags.kind !== 'proxy') {
			return OutputStream.failed(
				new RpcError('not_streaming', 'method is not streaming'),
			);
		}
		let req: { body: Uint8Array; localCaps: CapHandle[] };
		try {
			req = localEncode(serialize);
		} catch (e) {
			return OutputStream.failed(
				new RpcError('encode', e instanceof Error ? e.message : String(e), {
					cause: e,
				}),
			);
		}
		const queue = new AsyncQueue<OutputStreamEvent>();
		const controller = new AbortController();
		const onAbort = () => controller.abort(signal?.reason);
		signal?.addEventListener('abort', onAbort, { once: true });
		const call = makeLocalDynCall(req.body, req.localCaps);
		(async () => {
			let iterator: AsyncIterator<unknown> | null = null;
			let streamEncoders = server.errorEncoders(method);
			try {
				const { items, encodeItem, errorEncoders } = server.dispatchStream(
					method,
					call,
					controller.signal,
				);
				streamEncoders = errorEncoders;
				iterator = items[Symbol.asyncIterator]();
				while (!controller.signal.aborted) {
					const step = await iterator.next();
					if (step.done) {
						break;
					}
					const encoded = localEncode((out) => encodeItem(step.value, out));
					const decoded = localDecode(
						encoded.body,
						encoded.localCaps,
						deserialize,
					);
					queue.push({ kind: 'value', value: decoded });
				}
				if (controller.signal.aborted) {
					await iterator?.return?.().catch(() => {});
					return;
				}
				queue.push({ kind: 'end' });
			} catch (e) {
				if (!controller.signal.aborted) {
					queue.push({
						kind: 'error',
						error: mapLocalError(e, errorDecoders, streamEncoders),
					});
				}
			} finally {
				signal?.removeEventListener('abort', onAbort);
				queue.close();
			}
		})();
		return new OutputStream<T>(
			queue,
			() => {
				throw new Error('unexpected raw item in local stream');
			},
			window,
			() => {},
			() => {
				controller.abort();
				signal?.removeEventListener('abort', onAbort);
			},
		);
	}

	#deferredStream<T>(
		waitHandle: () => Promise<CapHandle>,
		method: number,
		window: number,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: StreamOptions,
	): OutputStream<T> {
		const queue = new AsyncQueue<OutputStreamEvent>();
		const controller = new AbortController();
		const signal = options?.signal;
		const onAbort = () => controller.abort(signal?.reason);
		signal?.addEventListener('abort', onAbort, { once: true });
		let inner: OutputStream<T> | null = null;
		(async () => {
			try {
				const handle = await waitHandle();
				if (controller.signal.aborted) {
					return;
				}
				inner = handle.requestStream(
					method,
					window,
					serialize,
					deserialize,
					errorDecoders,
					{ window: options?.window, signal: controller.signal },
				);
				for await (const item of inner) {
					if (controller.signal.aborted) {
						inner.cancel();
						return;
					}
					queue.push({ kind: 'value', value: item });
				}
				if (!controller.signal.aborted) {
					queue.push({ kind: 'end' });
				}
			} catch (e) {
				if (!controller.signal.aborted) {
					queue.push({
						kind: 'error',
						error: e instanceof Error ? e : new Error(String(e)),
					});
				}
			} finally {
				signal?.removeEventListener('abort', onAbort);
				queue.close();
			}
		})();
		return new OutputStream<T>(
			queue,
			() => {
				throw new Error('unexpected raw item in deferred stream');
			},
			options?.window ?? window,
			() => {},
			() => {
				controller.abort();
				inner?.cancel();
				signal?.removeEventListener('abort', onAbort);
			},
		);
	}

	async __proxyRequestRaw(
		method: number,
		body: Uint8Array,
		trackPromise: boolean,
		signal?: AbortSignal,
	): Promise<Uint8Array> {
		const resolved = await this.#resolveForProxy();
		const state = resolved.#state;
		if (state.kind === 'local') {
			const call = makeLocalDynCall(body, []);
			const encoded = await state.server.dispatchRequest(
				method,
				call,
				signal ?? new AbortController().signal,
			);
			if (encoded.promiseCaps !== undefined) {
				for (const [, h] of encoded.promiseCaps) {
					h.dispose();
				}
			}
			return encoded.body;
		}
		if (state.kind === 'remote') {
			const { ref } = state.held;
			return await ref.peer.proxyRequestRaw(
				{ kind: 'cap', value: ref.id },
				method,
				body,
				trackPromise,
				signal,
			);
		}
		throw new RpcError(
			'broken_promise',
			state.kind === 'broken' ? state.reason : 'unresolved capability',
		);
	}

	async *__proxyStreamRaw(
		method: number,
		body: Uint8Array,
		window: number,
		signal?: AbortSignal,
	): AsyncIterable<Uint8Array> {
		const resolved = await this.#resolveForProxy();
		const state = resolved.#state;
		if (state.kind === 'local') {
			const call = makeLocalDynCall(body, []);
			const { items, encodeItem } = state.server.dispatchStream(
				method,
				call,
				signal ?? new AbortController().signal,
			);
			for await (const item of items) {
				const out = new Output();
				encodeItem(item, out);
				yield out.into_inner();
			}
			return;
		}
		if (state.kind === 'remote') {
			const { ref } = state.held;
			for await (
				const chunk of ref.peer.proxyStreamRaw(
					{ kind: 'cap', value: ref.id },
					method,
					body,
					window,
					signal,
				)
			) {
				yield chunk;
			}
			return;
		}
		throw new RpcError(
			'broken_promise',
			state.kind === 'broken' ? state.reason : 'unresolved capability',
		);
	}

	__proxyNotifyRaw(method: number, body: Uint8Array): void {
		const send = (resolved: CapHandle) => {
			const state = resolved.#state;
			if (state.kind === 'local') {
				const call = makeLocalDynCall(body, []);
				Promise.resolve(state.server.dispatchNotification(method, call))
					.catch(() => {});
			} else if (state.kind === 'remote') {
				const { ref } = state.held;
				ref.peer.proxyNotifyRaw({ kind: 'cap', value: ref.id }, method, body);
			}
		};
		if (
			this.#state.kind === 'promised' ||
			this.#state.kind === 'incoming_promise'
		) {
			this.#resolveForProxy().then(send).catch(() => {});
		} else {
			send(this);
		}
	}

	async #resolveForProxy(): Promise<CapHandle> {
		if (this.#state.kind === 'promised') {
			return await this.#state.anchor.waitForPath(this.#state.path);
		}
		if (this.#state.kind === 'incoming_promise') {
			return await this.#state.state.wait();
		}
		return this;
	}
}

const EMPTY_ENCODERS: ReadonlyMap<number, ErrorEncoder> = new Map();

export class ProxyCapServer implements DynCapServer {
	readonly interfaceId = 0;
	readonly interfaceName = '<proxy>';
	readonly #target: CapHandle;

	constructor(target: CapHandle) {
		this.#target = target;
	}

	methodFlags(_id: number): CapMethodFlags {
		return { kind: 'proxy' };
	}

	errorEncoders(_id: number): ReadonlyMap<number, ErrorEncoder> {
		return EMPTY_ENCODERS;
	}

	async dispatchRequest(
		id: number,
		call: DynCall,
		signal: AbortSignal,
	): Promise<Encoded> {
		const body = await this.#target.__proxyRequestRaw(
			id,
			call.body,
			false,
			signal,
		);
		return { body, parked: [], pumps: [] };
	}

	dispatchStream(
		id: number,
		call: DynCall,
		signal: AbortSignal,
	): {
		items: AsyncIterable<unknown>;
		encodeItem: (item: unknown, output: Output) => void;
		errorEncoders: ReadonlyMap<number, ErrorEncoder>;
	} {
		return {
			items: this.#target.__proxyStreamRaw(
				id,
				call.body,
				DEFAULT_STREAM_WINDOW,
				signal,
			),
			encodeItem: (item, output) => {
				output.write(item as Uint8Array);
			},
			errorEncoders: EMPTY_ENCODERS,
		};
	}

	dispatchNotification(id: number, call: DynCall): Promise<void> {
		this.#target.__proxyNotifyRaw(id, call.body);
		return Promise.resolve();
	}

	onRelease(): void {
		this.#target.dispose();
	}
}

export function serialize(handle: CapHandle, output: Output): void {
	const host = encodeCapHost();
	if (host === null) {
		throw new PdsError(
			'InvalidValue',
			'a capability can only be serialized inside a bifrostlink message',
		);
	}
	if (host.localCaps !== undefined) {
		const idx = host.localCaps.length;
		host.localCaps.push(handle.retain());
		CapRef.serialize({ kind: 'sender_hosted', value: idx }, output);
		return;
	}
	const state = handle.__inspect();
	switch (state.kind) {
		case 'local': {
			const { id, rollback } = host.exportCap(state.server, state.raw);
			pushEncodeRollback(rollback);
			CapRef.serialize({ kind: 'sender_hosted', value: id }, output);
			return;
		}
		case 'remote': {
			const { ref, disposed } = state.held;
			if (disposed) {
				throw new RpcError(
					'broken_promise',
					'cannot serialize a disposed capability',
				);
			}
			if (ref.peer.rpcId === host.rpcId && ref.peer.peerKey === host.peerKey) {
				CapRef.serialize({ kind: 'receiver_hosted', value: ref.id }, output);
				return;
			}
			const proxy = new ProxyCapServer(handle.retain());
			const { id, rollback } = host.exportCap(proxy, proxy);
			pushEncodeRollback(() => {
				rollback();
				proxy.onRelease();
			});
			CapRef.serialize({ kind: 'sender_hosted', value: id }, output);
			return;
		}
		case 'promised': {
			const resolved = state.anchor.resolvedAt(state.path);
			if (resolved.kind === 'resolved') {
				serialize(resolved.handle, output);
				return;
			}
			if (resolved.kind === 'failed') {
				throw new RpcError('broken_promise', resolved.reason);
			}
			if (
				state.anchor.peer !== null &&
				state.anchor.peer.rpcId === host.rpcId &&
				state.anchor.peer.peerKey === host.peerKey
			) {
				state.anchor.markPipelined();
				const release = state.anchor.acquireSendToken();
				pushAfterSend(release);
				CapRef.serialize({
					kind: 'promise',
					value: {
						rid: BigInt(state.anchor.rid),
						path: new Uint32Array(state.path),
					},
				}, output);
				return;
			}
			const proxy = new ProxyCapServer(handle.retain());
			const { id, rollback } = host.exportCap(proxy, proxy);
			pushEncodeRollback(() => {
				rollback();
				proxy.onRelease();
			});
			CapRef.serialize({ kind: 'sender_hosted', value: id }, output);
			return;
		}
		case 'incoming_promise': {
			const resolved = state.state.tryResolved();
			if (resolved !== null) {
				serialize(resolved, output);
				return;
			}
			const proxy = new ProxyCapServer(handle.retain());
			const { id, rollback } = host.exportCap(proxy, proxy);
			pushEncodeRollback(() => {
				rollback();
				proxy.onRelease();
			});
			CapRef.serialize({ kind: 'sender_hosted', value: id }, output);
			return;
		}
		case 'broken':
			throw new RpcError('broken_promise', state.reason);
	}
}

export function deserialize(input: Input): CapHandle {
	const host = decodeCapHost();
	if (host === null) {
		throw new PdsError(
			'InvalidValue',
			'a capability can only be deserialized inside a bifrostlink message',
		);
	}
	const ref = CapRef.deserialize(input);
	if (host.localCaps !== undefined) {
		if (ref.kind === 'sender_hosted') {
			return host.localCaps[ref.value] ??
				CapHandle.__broken('invalid local capability index');
		}
		return CapHandle.__broken('unexpected capability ref in local decode');
	}
	switch (ref.kind) {
		case 'sender_hosted':
			return host.adoptSenderHosted(ref.value);
		case 'receiver_hosted':
			return host.resolveReceiverHosted(ref.value);
		case 'promise':
			return host.resolveIncomingPromise(
				Number(ref.value.rid),
				Array.from(ref.value.path),
			);
	}
}

export function size_of(_handle: CapHandle): number {
	return 1 + 5;
}
