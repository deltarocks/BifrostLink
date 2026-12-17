import { Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import {
	BifrostError,
	brokenWireError,
	type ErrorDecoder,
	type ErrorEncoder,
	errorToWireError,
	RawThrownError,
	RpcError,
	wireErrorToError,
	type WireErrorTy,
} from './error.ts';
import type { Ty as CapId } from './generated/CapId.ts';
import type { Ty as RequestId } from './generated/RequestId.ts';
import * as CapRef from './generated/CapRef.ts';
import * as internal from './internal.ts';
import type { CallTarget } from './internal.ts';
import type { Key } from './key.ts';
import { log } from './log.ts';
import type { PipeHost } from './pipe/host.ts';
import {
	type CapDecodeHost,
	type CapEncodeHost,
	type Cleanup,
	DecodeInput,
	EncodeOutput,
	type Parked,
	type Pump,
} from './resource.ts';
import { type ReconnectWaiter, STATIC_RECONNECT_WAITER } from './resume.ts';
import { Stream, type StreamOptions } from './stream_cap.ts';

export { RawThrownError };

export type Encoded = {
	body: Uint8Array;
	parked: Parked;
	pumps: Pump[];
	afterSend?: Cleanup[];
	promiseCaps?: Array<[number[], CapHandle]>;
	localCaps?: CapHandle[];
};

export type CapMethodFlags =
	| { kind: 'request'; cancel: boolean; bulk?: boolean }
	| { kind: 'notification'; blocking: boolean; bulk?: boolean }
	| { kind: 'proxy' };

export interface DynCall {
	readonly body: Uint8Array;
	readonly bulk?: boolean;
	decode<T>(deserialize: (input: DecodeInput) => T): T;
	encode(serialize: (output: EncodeOutput) => void): Encoded;
	encodePromise(
		serialize: (output: EncodeOutput) => void,
		collect: (resolve: (path: number[], handle: CapHandle) => void) => void,
	): Encoded;
}

export interface DynCapServer {
	readonly interfaceId: number;
	readonly interfaceName: string;
	readonly isResumable?: boolean;
	resumeId?(): Uint8Array | undefined;
	methodFlags(id: number): CapMethodFlags | undefined;
	errorEncoders(id: number): ReadonlyMap<number, ErrorEncoder>;
	dispatchRequest(
		id: number,
		call: DynCall,
		signal: AbortSignal,
	): Promise<Encoded>;
	dispatchNotification(id: number, call: DynCall): Promise<void>;
	onRelease?(): void;
	onRevoke?(reason: WireErrorTy): void;
}

export class RawCapControl {
	#revoked: WireErrorTy | null = null;
	#hooks: Array<(err: WireErrorTy) => void> = [];

	isRevoked(): boolean {
		return this.#revoked !== null;
	}

	revokedError(): WireErrorTy | null {
		return this.#revoked;
	}

	addHook(hook: (err: WireErrorTy) => void): () => void {
		if (this.#revoked !== null) {
			hook(this.#revoked);
			return () => {};
		}
		this.#hooks.push(hook);
		return () => {
			const idx = this.#hooks.indexOf(hook);
			if (idx >= 0) this.#hooks.splice(idx, 1);
		};
	}

	revoke(err: WireErrorTy): void {
		if (this.#revoked !== null) {
			return;
		}
		this.#revoked = err;
		const hooks = this.#hooks.splice(0);
		for (const h of hooks) {
			h(err);
		}
	}
}

export class CapControl<E = RpcError> {
	readonly #raw: RawCapControl;
	readonly #errorEncoders: ReadonlyMap<number, ErrorEncoder>;

	constructor(
		raw: RawCapControl,
		errorEncoders: ReadonlyMap<number, ErrorEncoder>,
	) {
		this.#raw = raw;
		this.#errorEncoders = errorEncoders;
	}

	get revoked(): boolean {
		return this.#raw.isRevoked();
	}

	revoke(reason: string | E): void {
		if (typeof reason === 'string') {
			this.#raw.revoke({
				kind: 'failure',
				value: { kind: 'revoked', value: reason },
			});
			return;
		}
		this.#raw.revoke(errorToWireError(reason, this.#errorEncoders));
	}
}

export interface CapPeer {
	readonly rpcId: number;
	readonly peerKey: Key;
	readonly peerBytes: Uint8Array;
	releaseCap(id: CapId, count: number): void;
	unregisterRemoteCap(ref: RemoteCapRef): void;
	finishPromise(rid: number): void;
	requestOnTarget<T>(
		target: CallTarget,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
		afterDeliver?: () => void,
		bulk?: boolean,
	): Promise<T>;
	requestPipelinedOnTarget<T>(
		target: CallTarget,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		extractCaps: (
			value: T,
			resolve: (path: number[], handle: CapHandle) => void,
		) => void,
		signal?: AbortSignal,
		afterDeliver?: () => void,
		bulk?: boolean,
	): CapPromise<T>;
	notifyOnTarget(
		target: CallTarget,
		method: number,
		serialize: (output: EncodeOutput) => void,
		afterDeliver?: () => void,
		bulk?: boolean,
	): void;
	proxyRequestRaw(
		target: CallTarget,
		method: number,
		body: Uint8Array,
		trackPromise: boolean,
		signal?: AbortSignal,
		afterDeliver?: () => void,
		bulk?: boolean,
	): Promise<Uint8Array>;
	proxyNotifyRaw(
		target: CallTarget,
		method: number,
		body: Uint8Array,
		afterDeliver?: () => void,
		bulk?: boolean,
	): void;
}

export type CapPath = readonly number[] | Uint32Array;

export function pathKey(path: CapPath): string {
	return path.join('.');
}

type AnchorState =
	| { kind: 'pending' }
	| { kind: 'resolved'; caps: Map<string, CapHandle> }
	| { kind: 'failed'; error: WireErrorTy };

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
		| { kind: 'failed'; error: WireErrorTy } {
		if (this.#state.kind === 'pending') {
			return { kind: 'pending' };
		}
		if (this.#state.kind === 'failed') {
			return { kind: 'failed', error: this.#state.error };
		}
		const handle = this.#state.caps.get(pathKey(path));
		if (handle === undefined) {
			return {
				kind: 'failed',
				error: brokenWireError('missing capability at promise path'),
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
			this.#state = {
				kind: 'failed',
				error: brokenWireError('promise disposed'),
			};
		} else {
			this.#state = { kind: 'resolved', caps };
		}
		this.#wakeAll();
		this.#maybeFinish();
	}

	fail(error: WireErrorTy | string): void {
		if (this.#state.kind !== 'pending') {
			return;
		}
		const wireErr = typeof error === 'string' ? brokenWireError(error) : error;
		this.#state = { kind: 'failed', error: wireErr };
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
			this.#state = {
				kind: 'failed',
				error: brokenWireError('promise disposed'),
			};
			for (const handle of caps.values()) {
				handle.dispose();
			}
		}
		this.#maybeFinish();
	}

	async waitForPath(
		path: readonly number[],
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
	): Promise<CapHandle> {
		while (this.#state.kind === 'pending') {
			await new Promise<void>((resolve) => this.#waiters.push(resolve));
		}
		const res = this.resolvedAt(path);
		if (res.kind === 'resolved') {
			return res.handle;
		}
		throw wireErrorToError(
			res.kind === 'failed' ? res.error : brokenWireError('promise failed'),
			errorDecoders,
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
		anchor.fail(errorToWireError(error, EMPTY_ENCODERS));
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
		this.#rejectionHandled = true;
		return this.#promise.then(onfulfilled, onrejected);
	}

	catch<TResult = never>(
		onrejected?:
			| ((reason: unknown) => TResult | PromiseLike<TResult>)
			| null,
	): Promise<T | TResult> {
		this.#awaited = true;
		this.#rejectionHandled = true;
		return this.#promise.catch(onrejected);
	}

	finally(onfinally?: (() => void) | null): Promise<T> {
		this.#awaited = true;
		this.#rejectionHandled = true;
		return this.#promise.finally(onfinally);
	}

	dispose(): void {
		if (!this.#awaited) {
			this.#suppressUnhandledRejection();
		}
		this.#anchor.dispose();
	}

	[Symbol.dispose](): void {
		this.dispose();
	}
}

type IncomingPromiseInner =
	| { kind: 'pending' }
	| { kind: 'resolved'; handle: CapHandle }
	| { kind: 'failed'; error: WireErrorTy };

export class IncomingPromiseState {
	#state: IncomingPromiseInner = { kind: 'pending' };
	#waiters: Array<() => void> = [];

	tryResolved(): CapHandle | null {
		return this.#state.kind === 'resolved' ? this.#state.handle : null;
	}

	resolve(handle: CapHandle): void {
		if (this.#state.kind !== 'pending') {
			return;
		}
		this.#state = { kind: 'resolved', handle };
		this.#wakeAll();
	}

	fail(error: WireErrorTy | string): void {
		if (this.#state.kind !== 'pending') {
			return;
		}
		const wireErr = typeof error === 'string' ? brokenWireError(error) : error;
		this.#state = { kind: 'failed', error: wireErr };
		this.#wakeAll();
	}

	async wait(
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
	): Promise<CapHandle> {
		while (this.#state.kind === 'pending') {
			await new Promise<void>((resolve) => this.#waiters.push(resolve));
		}
		if (this.#state.kind === 'resolved') {
			return this.#state.handle;
		}
		throw wireErrorToError(this.#state.error, errorDecoders);
	}

	#wakeAll(): void {
		const waiters = this.#waiters;
		this.#waiters = [];
		for (const w of waiters) {
			w();
		}
	}
}

export type RemoteCapStatus =
	| { kind: 'active' }
	| { kind: 'detached' }
	| { kind: 'revoked'; error: WireErrorTy };

export class RemoteCapRef {
	readonly peer: CapPeer;
	id: CapId;
	readonly resumable: boolean;
	readonly interfaceId: number;
	readonly resumeId: Uint8Array | null;
	refCount = 1;
	status: RemoteCapStatus = { kind: 'active' };
	#waiters: Array<() => void> = [];
	#revokeHooks: Array<(err: WireErrorTy) => void> = [];

	constructor(
		peer: CapPeer,
		id: CapId,
		resumable = false,
		interfaceId = 0,
		resumeId: Uint8Array | null = null,
	) {
		this.peer = peer;
		this.id = id;
		this.resumable = resumable;
		this.interfaceId = interfaceId;
		this.resumeId = resumeId;
	}

	pin(): () => void {
		this.refCount++;
		let released = false;
		return () => {
			if (released) return;
			released = true;
			releaseRemoteRef(this);
		};
	}

	markDetached(): void {
		if (this.status.kind !== 'active') {
			return;
		}
		this.status = { kind: 'detached' };
	}

	markActive(newId: CapId): void {
		if (this.status.kind === 'revoked') {
			return;
		}
		this.id = newId;
		this.status = { kind: 'active' };
		this.#wakeAll();
	}

	markRevoked(error: WireErrorTy): void {
		if (this.status.kind === 'revoked') {
			return;
		}
		this.status = { kind: 'revoked', error };
		this.#wakeAll();
		const hooks = this.#revokeHooks.splice(0);
		for (const h of hooks) {
			h(error);
		}
	}

	addRevokeHook(hook: (err: WireErrorTy) => void): () => void {
		if (this.status.kind === 'revoked') {
			hook(this.status.error);
			return () => {};
		}
		this.#revokeHooks.push(hook);
		return () => {
			const idx = this.#revokeHooks.indexOf(hook);
			if (idx >= 0) this.#revokeHooks.splice(idx, 1);
		};
	}

	async waitResumed(
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
	): Promise<void> {
		while (true) {
			if (signal?.aborted) {
				throw new RpcError('cancelled', 'wait cancelled');
			}
			if (this.status.kind === 'active') {
				return;
			}
			if (this.status.kind === 'revoked') {
				throw wireErrorToError(this.status.error, errorDecoders);
			}
			await new Promise<void>((resolve, reject) => {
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
					reject(new RpcError('cancelled', 'wait cancelled'));
				};
				this.#waiters.push(onWake);
				signal?.addEventListener('abort', onAbort, { once: true });
			});
		}
	}

	#wakeAll(): void {
		const list = this.#waiters.splice(0);
		for (const w of list) {
			w();
		}
	}
}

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
		ref.peer.unregisterRemoteCap(ref);
		if (ref.status.kind === 'active') {
			ref.peer.releaseCap(ref.id, 1);
		}
	}
}

const LOCAL_PIPE_HOST: PipeHost = {
	connect: () => null,
	report: () => {},
	join: () =>
		Promise.reject(new Error('pipes cannot be joined in local cap dispatch')),
	leave: () => {},
	sent: () => {},
};

function localEncode(
	serialize: (output: EncodeOutput) => void,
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
	const body = EncodeOutput.local(capHost).encode(serialize);
	return { body, localCaps };
}

function localDecode<T>(
	body: Uint8Array,
	localCaps: CapHandle[],
	deserialize: (input: DecodeInput) => T,
): T {
	const capHost: CapDecodeHost = {
		adoptSenderHosted: () => CapHandle.__broken('unexpected sender_hosted'),
		adoptResumable: () => CapHandle.__broken('unexpected resumable'),
		resolveReceiverHosted: () =>
			CapHandle.__broken('unexpected receiver_hosted'),
		resolveIncomingPromise: () =>
			CapHandle.__broken('unexpected incoming_promise'),
		localCaps,
	};
	return new DecodeInput(body, () => () => {}, LOCAL_PIPE_HOST, capHost)
		.decode(deserialize);
}

function makeLocalDynCall(
	body: Uint8Array,
	localCaps: CapHandle[],
	bulk = false,
): DynCall {
	return {
		body,
		bulk,
		decode<T>(deserialize: (input: DecodeInput) => T): T {
			return localDecode(body, localCaps, deserialize);
		},
		encode(serialize: (output: EncodeOutput) => void): Encoded {
			const res = localEncode(serialize);
			return {
				body: res.body,
				parked: [],
				pumps: [],
				localCaps: res.localCaps,
			};
		},
		encodePromise(
			serialize: (output: EncodeOutput) => void,
			collect: (resolve: (path: number[], handle: CapHandle) => void) => void,
		): Encoded {
			const res = localEncode(serialize);
			const promiseCaps: Array<[number[], CapHandle]> = [];
			collect((path, handle) => {
				promiseCaps.push([path, handle.retain()]);
			});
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

const EMPTY_ENCODERS: ReadonlyMap<number, ErrorEncoder> = new Map();
const EMPTY_DECODERS: ReadonlyMap<number, ErrorDecoder> = new Map();

type CapHandleState =
	| {
		kind: 'local';
		server: DynCapServer;
		raw: unknown;
		control?: RawCapControl;
	}
	| { kind: 'remote'; held: RemoteHeld }
	| { kind: 'promised'; anchor: PromiseAnchor; path: number[] }
	| { kind: 'incoming_promise'; state: IncomingPromiseState }
	| { kind: 'broken'; error: WireErrorTy };

export class CapHandle {
	readonly #state: CapHandleState;

	private constructor(state: CapHandleState) {
		this.#state = state;
		if (state.kind === 'remote') {
			capFinalizer.register(this, state.held, this);
		}
	}

	static local(
		server: DynCapServer,
		raw: unknown,
		control?: RawCapControl,
	): CapHandle {
		return new CapHandle({ kind: 'local', server, raw, control });
	}

	static localControlled(
		server: DynCapServer,
		raw: unknown,
	): [CapHandle, RawCapControl] {
		const control = new RawCapControl();
		return [
			new CapHandle({ kind: 'local', server, raw, control }),
			control,
		];
	}

	static __remoteRef(ref: RemoteCapRef): CapHandle {
		return new CapHandle({ kind: 'remote', held: { ref, disposed: false } });
	}

	static __remote(peer: CapPeer, id: CapId): CapHandle {
		const ref = new RemoteCapRef(peer, id, false, 0, null);
		return new CapHandle({ kind: 'remote', held: { ref, disposed: false } });
	}

	static __remoteResumable(
		peer: CapPeer,
		id: CapId,
		interfaceId: number,
		resumeId: Uint8Array,
	): [CapHandle, RemoteCapRef] {
		const ref = new RemoteCapRef(peer, id, true, interfaceId, resumeId);
		return [
			new CapHandle({ kind: 'remote', held: { ref, disposed: false } }),
			ref,
		];
	}

	static __promised(anchor: PromiseAnchor, path: number[]): CapHandle {
		return new CapHandle({ kind: 'promised', anchor, path });
	}

	static __incomingPromise(state: IncomingPromiseState): CapHandle {
		return new CapHandle({ kind: 'incoming_promise', state });
	}

	static __broken(reason: string): CapHandle {
		return new CapHandle({ kind: 'broken', error: brokenWireError(reason) });
	}

	static __brokenError(error: WireErrorTy): CapHandle {
		return new CapHandle({ kind: 'broken', error });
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

	resumeId(): Uint8Array | undefined {
		switch (this.#state.kind) {
			case 'remote':
				return this.#state.held.ref.resumeId ?? undefined;
			case 'local':
				return this.#state.server.resumeId?.();
			case 'promised': {
				const res = this.#state.anchor.resolvedAt(this.#state.path);
				return res.kind === 'resolved' ? res.handle.resumeId() : undefined;
			}
			case 'incoming_promise': {
				const res = this.#state.state.tryResolved();
				return res !== null ? res.resumeId() : undefined;
			}
			case 'broken':
				return undefined;
		}
	}

	reconnectWaiter(): ReconnectWaiter {
		if (this.#state.kind === 'remote') {
			const ref = this.#state.held.ref;
			if (ref.resumable) {
				return {
					waitReady: (errorDecoders, signal) =>
						ref.waitResumed(errorDecoders, signal),
				};
			}
			return STATIC_RECONNECT_WAITER;
		}
		if (this.#state.kind === 'promised') {
			const { anchor, path } = this.#state;
			return {
				waitReady: async (errorDecoders, signal) => {
					const h = await anchor.waitForPath(path, errorDecoders);
					await h.reconnectWaiter().waitReady(errorDecoders, signal);
				},
			};
		}
		if (this.#state.kind === 'incoming_promise') {
			const incoming = this.#state.state;
			return {
				waitReady: async (errorDecoders, signal) => {
					const h = await incoming.wait(errorDecoders);
					await h.reconnectWaiter().waitReady(errorDecoders, signal);
				},
			};
		}
		return STATIC_RECONNECT_WAITER;
	}

	__addRevokeHook(hook: (err: WireErrorTy) => void): () => void {
		if (this.#state.kind === 'remote') {
			return this.#state.held.ref.addRevokeHook(hook);
		}
		if (this.#state.kind === 'local' && this.#state.control !== undefined) {
			return this.#state.control.addHook(hook);
		}
		return () => {};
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

	#checkRemoteStatus(
		ref: RemoteCapRef,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
	): Error | null {
		if (ref.status.kind === 'detached') {
			return new RpcError(
				'disconnected',
				'capability detached during reconnect',
			);
		}
		if (ref.status.kind === 'revoked') {
			return wireErrorToError(ref.status.error, errorDecoders);
		}
		return null;
	}

	request<T>(
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
		bulk = false,
	): Promise<T> {
		if (signal?.aborted) {
			return Promise.reject(signal.reason);
		}
		switch (this.#state.kind) {
			case 'local': {
				const revoked = this.#state.control?.revokedError();
				if (revoked !== null && revoked !== undefined) {
					return Promise.reject(wireErrorToError(revoked, errorDecoders));
				}
				return this.#localRequest(
					this.#state.server,
					method,
					serialize,
					deserialize,
					errorDecoders,
					signal,
					bulk,
				);
			}
			case 'remote': {
				const { ref, disposed } = this.#state.held;
				if (disposed) {
					return Promise.reject(
						new RpcError('broken_promise', 'capability already disposed'),
					);
				}
				const err = this.#checkRemoteStatus(ref, errorDecoders);
				if (err !== null) {
					return Promise.reject(err);
				}
				return ref.peer
					.requestOnTarget(
						{ kind: 'cap', value: ref.id },
						method,
						serialize,
						deserialize,
						errorDecoders,
						signal,
						undefined,
						bulk,
					)
					.finally(() => {
						void this.#state;
					});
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
						bulk,
					);
				}
				if (state.kind === 'failed') {
					return Promise.reject(
						wireErrorToError(state.error, errorDecoders),
					);
				}
				anchor.markPipelined();
				if (anchor.peer !== null) {
					const release = anchor.acquireSendToken();
					return anchor.peer.requestOnTarget(
						{
							kind: 'promise',
							value: {
								rid: anchor.rid as RequestId,
								path: new Uint32Array(path),
							},
						},
						method,
						serialize,
						deserialize,
						errorDecoders,
						signal,
						release,
						bulk,
					);
				}
				return anchor.waitForPath(path, errorDecoders).then((h) =>
					h.request(method, serialize, deserialize, errorDecoders, signal, bulk)
				);
			}
			case 'incoming_promise':
				return this.#state.state.wait(errorDecoders).then((h) =>
					h.request(method, serialize, deserialize, errorDecoders, signal, bulk)
				);
			case 'broken':
				return Promise.reject(
					wireErrorToError(this.#state.error, errorDecoders),
				);
		}
	}

	requestPipelined<T>(
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		extractCaps: (
			value: T,
			resolve: (path: number[], handle: CapHandle) => void,
		) => void,
		signal?: AbortSignal,
		bulk = false,
	): CapPromise<T> {
		if (signal?.aborted) {
			const err = signal.reason instanceof Error
				? signal.reason
				: new RpcError('cancelled', String(signal.reason ?? 'cancelled'));
			return CapPromise.failed(err);
		}
		switch (this.#state.kind) {
			case 'local': {
				const revoked = this.#state.control?.revokedError();
				if (revoked !== null && revoked !== undefined) {
					return CapPromise.failed(wireErrorToError(revoked, errorDecoders));
				}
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
							bulk,
						);
						const caps = new Map<string, CapHandle>();
						extractCaps(value, (p, h) => {
							caps.set(pathKey(p), h);
						});
						anchor.resolve(caps);
						return value;
					} catch (e) {
						anchor.fail(
							errorToWireError(e, server.errorEncoders(method)),
						);
						throw e;
					}
				});
			}
			case 'remote': {
				const { ref, disposed } = this.#state.held;
				if (disposed) {
					return CapPromise.failed(
						new RpcError('broken_promise', 'capability already disposed'),
					);
				}
				const err = this.#checkRemoteStatus(ref, errorDecoders);
				if (err !== null) {
					return CapPromise.failed(err);
				}
				const cp = ref.peer.requestPipelinedOnTarget(
					{ kind: 'cap', value: ref.id },
					method,
					serialize,
					deserialize,
					errorDecoders,
					extractCaps,
					signal,
					undefined,
					bulk,
				);
				cp.then(() => void this.#state, () => void this.#state);
				return cp;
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
						bulk,
					);
				}
				if (state.kind === 'failed') {
					return CapPromise.failed(
						wireErrorToError(state.error, errorDecoders),
					);
				}
				anchor.markPipelined();
				if (anchor.peer !== null) {
					const release = anchor.acquireSendToken();
					return anchor.peer.requestPipelinedOnTarget(
						{
							kind: 'promise',
							value: {
								rid: anchor.rid as RequestId,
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
						bulk,
					);
				}
				return CapPromise.__create(null, 0, async (childAnchor) => {
					try {
						const resolved = await anchor.waitForPath(path, errorDecoders);
						const value = await resolved.requestPipelined(
							method,
							serialize,
							deserialize,
							errorDecoders,
							extractCaps,
							signal,
							bulk,
						);
						const caps = new Map<string, CapHandle>();
						extractCaps(value, (p, h) => {
							caps.set(pathKey(p), h);
						});
						childAnchor.resolve(caps);
						return value;
					} catch (e) {
						childAnchor.fail(errorToWireError(e, EMPTY_ENCODERS));
						throw e;
					}
				});
			}
			case 'incoming_promise': {
				const incoming = this.#state.state;
				return CapPromise.__create(null, 0, async (childAnchor) => {
					try {
						const resolved = await incoming.wait(errorDecoders);
						const value = await resolved.requestPipelined(
							method,
							serialize,
							deserialize,
							errorDecoders,
							extractCaps,
							signal,
							bulk,
						);
						const caps = new Map<string, CapHandle>();
						extractCaps(value, (p, h) => {
							caps.set(pathKey(p), h);
						});
						childAnchor.resolve(caps);
						return value;
					} catch (e) {
						childAnchor.fail(errorToWireError(e, EMPTY_ENCODERS));
						throw e;
					}
				});
			}
			case 'broken':
				return CapPromise.failed(
					wireErrorToError(this.#state.error, errorDecoders),
				);
		}
	}

	requestStreamCap<T>(
		method: number,
		window: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		options?: StreamOptions,
	): Stream<T> {
		if (options?.signal?.aborted) {
			return Stream.failed(
				options.signal.reason instanceof Error
					? options.signal.reason
					: new RpcError(
						'cancelled',
						String(options.signal.reason ?? 'cancelled'),
					),
			);
		}
		const cp = this.requestPipelined<CapHandle>(
			method,
			serialize,
			deserializeCap,
			errorDecoders,
			(capHandle, resolve) => resolve([], capHandle),
			options?.signal,
		);
		// Suppress unhandled rejection on the setup promise since pipelined pull() observes it.
		cp.catch(() => {});
		return Stream.__fromActiveCap<T>(
			cp.__capAt([]),
			window,
			deserialize,
			errorDecoders,
			options,
			() => {
				void this.#state;
				cp.dispose();
			},
		);
	}

	notify(
		method: number,
		serialize: (output: EncodeOutput) => void,
		bulk = false,
	): void {
		switch (this.#state.kind) {
			case 'local': {
				if (this.#state.control?.isRevoked()) {
					return;
				}
				const server = this.#state.server;
				const flags = server.methodFlags(method);
				if (flags === undefined) {
					return;
				}
				const req = localEncode(serialize);
				const call = makeLocalDynCall(req.body, req.localCaps, bulk);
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
				const { ref, disposed } = this.#state.held;
				if (disposed || ref.status.kind !== 'active') {
					return;
				}
				ref.peer.notifyOnTarget(
					{ kind: 'cap', value: ref.id },
					method,
					serialize,
					undefined,
					bulk,
				);
				return;
			}
			case 'promised': {
				const { anchor, path } = this.#state;
				const state = anchor.resolvedAt(path);
				if (state.kind === 'resolved') {
					state.handle.notify(method, serialize, bulk);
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
								rid: anchor.rid as RequestId,
								path: new Uint32Array(path),
							},
						},
						method,
						serialize,
						release,
						bulk,
					);
					return;
				}
				anchor.waitForPath(path).then((h) => h.notify(method, serialize, bulk))
					.catch(() => {});
				return;
			}
			case 'incoming_promise':
				this.#state.state.wait().then((h) => h.notify(method, serialize, bulk))
					.catch(() => {});
				return;
			case 'broken':
				return;
		}
	}

	async #localRequest<T>(
		server: DynCapServer,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder>,
		signal?: AbortSignal,
		bulk = false,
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
		const call = makeLocalDynCall(req.body, req.localCaps, bulk);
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

	async __proxyRequestRaw(
		method: number,
		body: Uint8Array,
		trackPromise: boolean,
		signal?: AbortSignal,
		bulk = false,
	): Promise<Uint8Array> {
		const resolved = await this.#resolveForProxy();
		const state = resolved.#state;
		if (state.kind === 'local') {
			const revoked = state.control?.revokedError();
			if (revoked !== null && revoked !== undefined) {
				throw wireErrorToError(revoked, EMPTY_DECODERS);
			}
			const call = makeLocalDynCall(body, [], bulk);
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
			const err = this.#checkRemoteStatus(ref, EMPTY_DECODERS);
			if (err !== null) {
				throw err;
			}
			try {
				return await ref.peer.proxyRequestRaw(
					{ kind: 'cap', value: ref.id },
					method,
					body,
					trackPromise,
					signal,
					undefined,
					bulk,
				);
			} finally {
				void this.#state;
			}
		}
		throw wireErrorToError(
			state.kind === 'broken'
				? state.error
				: brokenWireError('unresolved capability'),
			EMPTY_DECODERS,
		);
	}

	__proxyNotifyRaw(method: number, body: Uint8Array, bulk = false): void {
		const send = (resolved: CapHandle) => {
			const state = resolved.#state;
			if (state.kind === 'local') {
				if (state.control?.isRevoked()) return;
				const call = makeLocalDynCall(body, [], bulk);
				Promise.resolve(state.server.dispatchNotification(method, call))
					.catch(() => {});
			} else if (state.kind === 'remote') {
				const { ref } = state.held;
				if (ref.status.kind !== 'active') return;
				ref.peer.proxyNotifyRaw(
					{ kind: 'cap', value: ref.id },
					method,
					body,
					undefined,
					bulk,
				);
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

export class ProxyCapServer implements DynCapServer {
	readonly interfaceId: number;
	readonly interfaceName = '<proxy>';
	readonly isResumable: boolean;
	readonly #resumeId: Uint8Array | undefined;
	readonly #target: CapHandle;
	readonly control = new RawCapControl();
	#unhookRevoke: (() => void) | null = null;

	constructor(
		target: CapHandle,
		opts?: {
			interfaceId?: number;
			isResumable?: boolean;
			resumeId?: Uint8Array;
		},
	) {
		this.#target = target;
		this.interfaceId = opts?.interfaceId ?? 0;
		this.isResumable = opts?.isResumable ?? false;
		this.#resumeId = opts?.resumeId;
		this.#unhookRevoke = target.__addRevokeHook((err) => {
			this.control.revoke(err);
		});
	}

	resumeId(): Uint8Array | undefined {
		return this.#resumeId;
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
			call.bulk ?? false,
		);
		return { body, parked: [], pumps: [] };
	}

	dispatchNotification(id: number, call: DynCall): Promise<void> {
		this.#target.__proxyNotifyRaw(id, call.body, call.bulk ?? false);
		return Promise.resolve();
	}

	onRelease(): void {
		this.#unhookRevoke?.();
		this.#unhookRevoke = null;
		this.#target.dispose();
	}
}

export function serialize(handle: CapHandle, output: EncodeOutput): void {
	const host = output.capHost;
	if (host === null) {
		throw new PdsError(
			'InvalidValue',
			'a capability can only be serialized inside a bifrostlink message',
		);
	}
	if (host.localCaps !== undefined) {
		const idx = host.localCaps.length;
		host.localCaps.push(handle.retain());
		CapRef.serialize({ kind: 'sender_hosted', value: idx as CapId }, output);
		return;
	}
	const state = handle.__inspect();
	switch (state.kind) {
		case 'local': {
			const { id, resumable, rollback } = host.exportCap(
				state.server,
				state.raw,
				state.control,
				output.ownerCap,
			);
			output.rollbacks.push(rollback);
			if (resumable !== undefined) {
				CapRef.serialize({
					kind: 'resumable',
					value: {
						id,
						interface_id: resumable.interfaceId,
						resume_id: resumable.resumeId,
					},
				}, output);
			} else {
				CapRef.serialize({ kind: 'sender_hosted', value: id }, output);
			}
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
			const { id, rollback } = host.exportCap(
				proxy,
				proxy,
				proxy.control,
				output.ownerCap,
			);
			output.rollbacks.push(() => {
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
				throw wireErrorToError(resolved.error, EMPTY_DECODERS);
			}
			if (
				state.anchor.peer !== null &&
				state.anchor.peer.rpcId === host.rpcId &&
				state.anchor.peer.peerKey === host.peerKey
			) {
				state.anchor.markPipelined();
				const release = state.anchor.acquireSendToken();
				output.afterSend.push(release);
				CapRef.serialize({
					kind: 'promise',
					value: {
						rid: state.anchor.rid as RequestId,
						path: new Uint32Array(state.path),
					},
				}, output);
				return;
			}
			const proxy = new ProxyCapServer(handle.retain());
			const { id, rollback } = host.exportCap(
				proxy,
				proxy,
				proxy.control,
				output.ownerCap,
			);
			output.rollbacks.push(() => {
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
			const { id, rollback } = host.exportCap(
				proxy,
				proxy,
				proxy.control,
				output.ownerCap,
			);
			output.rollbacks.push(() => {
				rollback();
				proxy.onRelease();
			});
			CapRef.serialize({ kind: 'sender_hosted', value: id }, output);
			return;
		}
		case 'broken':
			throw wireErrorToError(state.error, EMPTY_DECODERS);
	}
}

export function deserialize(input: DecodeInput): CapHandle {
	return deserializeCap(input);
}

function deserializeCap(input: DecodeInput): CapHandle {
	const host = input.capHost;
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
		case 'resumable':
			return host.adoptResumable(
				ref.value.id,
				ref.value.interface_id,
				ref.value.resume_id,
			);
		case 'receiver_hosted':
			return host.resolveReceiverHosted(ref.value);
		case 'promise':
			return host.resolveIncomingPromise(
				ref.value.rid,
				Array.from(ref.value.path),
			);
	}
}

export function size_of(_handle: CapHandle): number {
	return 1 + 5;
}
