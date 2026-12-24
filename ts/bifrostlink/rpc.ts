import { type Input, Output } from '@deltarocks/pds-bytes-runtime';
import {
	CapHandle,
	type CapPeer,
	CapPromise,
	deserialize as capDeserialize,
	type DynCall,
	type DynCapServer,
	type Encoded,
	IncomingPromiseState,
	pathKey,
	ProxyCapServer,
	type RawCapControl,
	RawThrownError,
	RemoteCapRef,
} from './cap.ts';
import {
	BadRequestError,
	brokenWireError,
	type ErrorDecoder,
	type ErrorEncoder,
	errorToWireError,
	RpcError,
	rpcErrorToWireError,
	wireErrorToError,
	type WireErrorTy,
} from './error.ts';
import type * as CapSyncEntry from './generated/CapSyncEntry.ts';
import type * as CapSyncStatus from './generated/CapSyncStatus.ts';
import * as Header from './generated/Header.ts';
import type { Ty as CapId } from './generated/CapId.ts';
import type * as ResponseStatus from './generated/ResponseStatus.ts';
import type * as RpcFailure from './generated/RpcFailure.ts';
import type * as ThrownError from './generated/ThrownError.ts';
import type { Link } from './hello.ts';
import * as internal from './internal.ts';
import type { CallTarget } from './internal.ts';
import { bytesOf, type Key, keyOf } from './key.ts';
import { log } from './log.ts';
import { CAPACITY, PEER } from './link.ts';
import {
	type Addressing,
	CONTROL,
	type Lane,
	Outbox,
	type Withdrawn,
} from './outbox.ts';
import * as packet from './packet.ts';
import {
	type CarrierOpen,
	INBAND,
	INBAND_RANK,
	readHello,
	type Role,
	type SessionHost,
	sessionKey,
	Shared,
	spawn,
} from './pipe/driver.ts';
import { type PipeHost, type PipeStream, SESSION } from './pipe/host.ts';
import {
	closeStream,
	type Outcome,
	Pipe,
	PipeAccept,
	type PipeCarrier,
	type PipeProvider,
	PipeReadAccept,
	PipeReader,
	PipeWriteAccept,
	PipeWriter,
} from './pipe/mod.ts';
import {
	Broker,
	decodeTicket,
	encodeTicket,
	type Message,
	newToken,
	type Outgoing,
} from './pipe/rendezvous.ts';
import {
	defaultSessionConfig,
	type Frame,
	type SessionConfig,
} from './pipe/session.ts';
import {
	type CapDecodeHost,
	type CapEncodeHost,
	type Cleanup,
	DecodeInput,
	EncodeOutput,
	type Parked,
	type PipePairFn,
	type Pump,
	type ResourceId,
	ResourceIds,
} from './resource.ts';
import type { ReconnectWaiter } from './resume.ts';
import { type RouteEvent, RouteSet } from './route.ts';
import {
	abortable,
	AsyncQueue,
	ByteReader,
	type Duplex,
	duplexPair,
} from './stream.ts';
import {
	DEFAULT_STREAM_WINDOW,
	Stream,
	STREAM_INTERFACE_ID,
	type StreamOptions,
} from './stream_cap.ts';

export const DEFAULT_CAP_GRACE_MS = 60_000;
const MAX_REVOKED_TOMBSTONES = 4096;

export type Port = Duplex;

export interface AddressCodec<A> {
	encode(address: A, output: Output): void;
	decode(input: Input): A;
}

export class AlreadyConnectedError extends Error {
	override name = 'AlreadyConnectedError';

	constructor() {
		super('a connection to this address already exists');
	}
}

export class ForgottenError extends Error {
	override name = 'ForgottenError';
	constructor(
		message = 'the address was forgotten before a route to it appeared',
	) {
		super(message);
	}
}

export type WaitOptions = { signal?: AbortSignal };

export type { Encoded };

export type RequestHandler<A> = (
	from: A,
	call: Call<A>,
	signal: AbortSignal,
) => Promise<Encoded> | Encoded;

export type NotificationHandler<A> = (
	from: A,
	call: Call<A>,
) => Promise<void> | void;

export type ResumeCapHandler<A> = (
	from: A,
	resumeId: Uint8Array,
) => Promise<CapHandle> | CapHandle;

export type DatagramHandler<A> = (from: A, payload: Uint8Array) => void;

function local(to: Key): Addressing {
	return { kind: 'local', to };
}

export type Transit =
	| { kind: 'request'; service: number; method: number }
	| { kind: 'response' };

export type RpcOptions<A> = {
	codec: AddressCodec<A>;
	indexCapacity?: number;
	capGraceMs?: number;
	sessionConfig?: Partial<SessionConfig>;
	importRoute?(me: A, neighbor: A, to: A, path: A[]): boolean;
	exportRoute?(me: A, neighbor: A, to: A, path: A[]): boolean;
	forward?(
		me: A,
		arrivedFrom: A,
		sender: A,
		receiver: A,
		transit: Transit,
	): boolean;
};

const EMPTY_DECODERS: ReadonlyMap<number, ErrorDecoder> = new Map();

type Endpoint<A> =
	| {
		kind: 'request';
		cancellable: boolean;
		errorEncoders: ReadonlyMap<number, ErrorEncoder>;
		handler: RequestHandler<A>;
	}
	| {
		kind: 'notification';
		blocking: boolean;
		handler: NotificationHandler<A>;
	};

type UnaryCompletion =
	| { ok: Uint8Array }
	| { error: Error; wireError?: WireErrorTy };

type Held = {
	message: Uint8Array;
	lane?: Lane;
	rid?: number;
	resources?: Parked;
};

type PendingResponse = {
	target: Key;
	raw?: boolean;
	errorDecoders: ReadonlyMap<number, ErrorDecoder>;
	complete: (result: UnaryCompletion) => void;
};

type ExportedCap = {
	holder: Key;
	id: CapId;
	refCount: number;
	server: DynCapServer;
	raw: unknown;
	control: RawCapControl | null;
	unhookControl: (() => void) | null;
	ownerCap: CapId | null;
	resumable: boolean;
	interfaceId: number;
	resumeId: Uint8Array | null;
	resumeKey: string | null;
	scopedRequests: Set<string>;
	scopedChildCaps: Set<CapId>;
	scopedPipes: Set<ResourceId>;
};

type GraceCap = {
	holder: Key;
	interfaceId: number;
	resumeId: Uint8Array;
	resumeKey: string;
	server: DynCapServer;
	raw: unknown;
	control: RawCapControl | null;
	unhookControl: (() => void) | null;
	scopedPipes: Set<ResourceId>;
	timer: ReturnType<typeof setTimeout>;
};

type QueuedPromiseCall = {
	path: number[];
	method: number;
	rid: number | null;
	bulk: boolean;
	trackPromise: boolean;
	body: Uint8Array;
};

type PromiseSlot =
	| {
		kind: 'pending';
		callerKey: Key;
		callerBytes: Uint8Array;
		queued: QueuedPromiseCall[];
		argWaiters: Array<[number[], IncomingPromiseState]>;
	}
	| {
		kind: 'resolved';
		callerKey: Key;
		caps: Map<string, CapHandle>;
	}
	| {
		kind: 'failed';
		callerKey: Key;
		error: WireErrorTy;
	};

const PROMISE_QUEUE_LIMIT = 256;
let nextRpcId = 1;

type RunningEntry = {
	senderKey: Key;
	rid: number;
	bulk: boolean;
	trackPromise: boolean;
	ownerCap: CapId | null;
	controller: AbortController;
};

function resumeKeyOf(
	holder: Key,
	interfaceId: number,
	resumeId: Uint8Array,
): string {
	return `${holder}:${interfaceId}:${keyOf(resumeId)}`;
}

function recordTombstone(
	map: Map<string, WireErrorTy>,
	key: string,
	reason: WireErrorTy,
): void {
	if (map.has(key)) {
		map.delete(key);
	} else if (map.size >= MAX_REVOKED_TOMBSTONES) {
		const oldest = map.keys().next().value;
		if (oldest !== undefined) {
			map.delete(oldest);
		}
	}
	map.set(key, reason);
}

type OfferedPipe = { peer: Key; outcome: AsyncQueue<Outcome> };

type PendingSession = {
	peer: Key;
	hint: string;
	accept: (stream: PipeStream) => void;
};

type SessionEntry = { peer: Key; shared: Shared; stop: () => void };

type Joined =
	| { kind: 'local'; stream: PipeStream }
	| {
		kind: 'peer';
		peer: Uint8Array;
		handle: Extract<Message, { kind: 'joined' }>['handle'];
	};

type JoinWait = {
	rendezvous: Key;
	resolve: (joined: Joined) => void;
	reject: (e: Error) => void;
};

function joinKey(token: Uint8Array, offerer: boolean): string {
	return `${offerer ? 'o' : 'c'}:${keyOf(token)}`;
}

const PARKED_LIMIT = 4096;
const MAX_REQUEST_ID = 2 ** 53 - 1;
const EMPTY = new Uint8Array(0);

function hex(service: number): string {
	return `0x${service.toString(16).padStart(8, '0')}`;
}

function errorMessage(e: unknown): string {
	return e instanceof Error ? e.message : String(e);
}

function encodeWith(
	destination: Uint8Array,
	serialize: (output: EncodeOutput) => void,
	pipePair: PipePairFn,
	capHost: CapEncodeHost,
	resourceIds: ResourceIds,
	ownerCap: CapId | null = null,
): Encoded {
	const output = EncodeOutput.peer(
		destination,
		pipePair,
		capHost,
		resourceIds,
		ownerCap,
	);
	const body = output.encode(serialize);
	return {
		body,
		parked: output.parked,
		pumps: output.pumps,
		afterSend: output.afterSend,
	};
}

function runAfterSend(encoded: Encoded, extra?: () => void): void {
	if (encoded.afterSend !== undefined) {
		for (const done of encoded.afterSend) {
			done();
		}
	}
	extra?.();
}

function disposePromiseCaps(encoded: Encoded | null | undefined): void {
	if (encoded?.promiseCaps !== undefined) {
		for (const [, handle] of encoded.promiseCaps) {
			handle.dispose();
		}
		encoded.promiseCaps = undefined;
	}
}

function decodeThrownError(
	thrown: ThrownError.Ty,
	decoders: ReadonlyMap<number, ErrorDecoder>,
): Error {
	const decoder = decoders.get(thrown.id);
	if (decoder === undefined) {
		return new RpcError(
			'unknown_error',
			`unknown remote error ${thrown.name} (${
				hex(thrown.id)
			}): ${thrown.message}`,
			{
				errorId: thrown.id,
				errorName: thrown.name,
				remoteMessage: thrown.message,
				body: thrown.body,
			},
		);
	}
	try {
		return internal.decodeBody(thrown.body, decoder);
	} catch (e) {
		return new RpcError(
			'malformed_error',
			`malformed remote error ${thrown.name} (${
				hex(thrown.id)
			}): ${thrown.message}`,
			{
				errorId: thrown.id,
				errorName: thrown.name,
				remoteMessage: thrown.message,
				cause: e,
			},
		);
	}
}

function encodeHandlerError(
	rid: number,
	error: unknown,
	encoders: ReadonlyMap<number, ErrorEncoder>,
	bulk = false,
): { packet: Uint8Array; wireError: WireErrorTy } {
	const wireError = errorToWireError(error, encoders);
	return {
		packet: internal.responseWireError(rid, wireError, bulk),
		wireError,
	};
}

class Connection {
	readonly outbox: Outbox;
	readonly acks = new Map<number, Withdrawn>();
	#reader: ReadableStreamDefaultReader<Uint8Array>;
	#writer: WritableStreamDefaultWriter<Uint8Array>;
	#closed = false;

	constructor(
		readonly key: Key,
		port: Port,
		capacity: number,
		onMessage: (
			connection: Connection,
			message: Uint8Array,
		) => Promise<void>,
		onEnd: (connection: Connection) => void,
	) {
		const outbox = this.outbox = new Outbox(key, capacity);
		outbox.onOverflow = () => {
			log.warn('peer stopped reading, dropping its connection');
			this.close();
		};
		const reader = this.#reader = port.readable.getReader();
		const writer = this.#writer = port.writable.getWriter();
		(async () => {
			try {
				while (true) {
					const { value, done } = await reader.read();
					if (done) {
						break;
					}
					await onMessage(this, value);
				}
			} catch (e) {
				if (!this.#closed) {
					log.debug('port read failed', e);
				}
			}
			this.close();
			onEnd(this);
		})();
		(async () => {
			try {
				while (true) {
					const message = await outbox.next();
					if (message === null) {
						break;
					}
					await writer.write(message);
				}
			} catch (e) {
				if (!this.#closed) {
					log.debug('port write failed', e);
				}
			}
			this.close();
		})();
	}

	get closed(): boolean {
		return this.#closed;
	}

	close(): void {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.outbox.close();
		this.#reader.cancel().catch(() => {});
		this.#writer.close().catch(() => {});
	}
}

export class Call<A> implements DynCall {
	readonly #rpc: Rpc<A>;
	readonly #fromKey: Key;
	readonly #fromBytes: Uint8Array;

	constructor(
		rpc: Rpc<A>,
		readonly from: A,
		fromKey: Key,
		fromBytes: Uint8Array,
		readonly body: Uint8Array,
		readonly bulk = false,
	) {
		this.#rpc = rpc;
		this.#fromKey = fromKey;
		this.#fromBytes = fromBytes;
	}

	decode<T>(deserialize: (input: DecodeInput) => T): T {
		try {
			return this.#rpc.__decodeFrom(
				this.#fromKey,
				this.#fromBytes,
				this.body,
				deserialize,
			);
		} catch (e) {
			log.warn('malformed message', this.from, e);
			throw new BadRequestError(errorMessage(e), e);
		}
	}

	encode(serialize: (output: EncodeOutput) => void): Encoded {
		return encodeWith(
			this.#fromBytes,
			serialize,
			(hint) => this.#rpc.pipePair(hint),
			this.#rpc.__capEncodeHost(this.#fromKey),
			this.#rpc.__resourceIds,
		);
	}

	encodePromise(
		serialize: (output: EncodeOutput) => void,
		collect: (resolve: (path: number[], handle: CapHandle) => void) => void,
	): Encoded {
		const encoded = encodeWith(
			this.#fromBytes,
			serialize,
			(hint) => this.#rpc.pipePair(hint),
			this.#rpc.__capEncodeHost(this.#fromKey),
			this.#rpc.__resourceIds,
		);
		const promiseCaps: Array<[number[], CapHandle]> = [];
		try {
			collect((path, handle) => {
				promiseCaps.push([path, handle.retain()]);
			});
			return { ...encoded, promiseCaps };
		} catch (e) {
			for (const [, h] of promiseCaps) {
				h.dispose();
			}
			throw e;
		}
	}
}

export class Remote<A> {
	readonly #streamWindow: number;

	constructor(
		readonly rpc: Rpc<A>,
		readonly address: A,
		streamWindow = DEFAULT_STREAM_WINDOW,
	) {
		this.#streamWindow = Math.max(1, streamWindow);
	}

	get streamWindow(): number {
		return this.#streamWindow;
	}

	withStreamWindow(window: number): Remote<A> {
		return new Remote(this.rpc, this.address, Math.max(1, window));
	}

	waitForConnection(opts?: WaitOptions): Promise<void> {
		return this.rpc.waitForConnectionTo(this.address, opts);
	}

	reconnectWaiter(): ReconnectWaiter {
		return {
			waitReady: (_errorDecoders, signal) => this.waitForConnection({ signal }),
		};
	}

	request<T>(
		service: number,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		signal?: AbortSignal,
		bulk = false,
	): Promise<T> {
		return this.rpc.__request(
			this.address,
			service,
			method,
			serialize,
			deserialize,
			errorDecoders,
			signal,
			bulk,
		);
	}

	requestPipelined<T>(
		service: number,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		extractCaps: (
			value: T,
			resolve: (path: number[], handle: CapHandle) => void,
		) => void,
		signal?: AbortSignal,
		bulk = false,
	): CapPromise<T> {
		return this.rpc.__requestPipelined(
			this.address,
			service,
			method,
			serialize,
			deserialize,
			errorDecoders,
			extractCaps,
			signal,
			bulk,
		);
	}

	requestStreamCap<T>(
		service: number,
		method: number,
		defaultWindow: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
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
		const window = Math.max(1, options?.window ?? defaultWindow);
		const cp = this.requestPipelined<CapHandle>(
			service,
			method,
			serialize,
			capDeserialize,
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
			() => cp.dispose(),
		);
	}

	notify(
		service: number,
		method: number,
		serialize: (output: EncodeOutput) => void,
		bulk = false,
	): void {
		this.rpc.__notify(this.address, service, method, serialize, bulk);
	}

	resumeCap(
		interfaceId: number,
		resumeId: Uint8Array,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
	): Promise<CapHandle> {
		return this.rpc.__resumeCap(
			this.address,
			interfaceId,
			resumeId,
			errorDecoders,
		);
	}

	datagram(channel: bigint, payload: Uint8Array): boolean {
		return this.rpc.__datagram(this.address, channel, payload);
	}

	pipe(hint: string): Promise<[Pipe, PipeAccept]> {
		return this.rpc.__pipe(this.address, hint);
	}

	async readPipe(hint: string): Promise<[PipeReader, PipeWriteAccept]> {
		const [pipe, accept] = await this.pipe(hint);
		return [PipeReader.__fromPipe(pipe), new PipeWriteAccept(accept)];
	}

	async writePipe(hint: string): Promise<[PipeWriter, PipeReadAccept]> {
		const [pipe, accept] = await this.pipe(hint);
		return [PipeWriter.__fromPipe(pipe), new PipeReadAccept(accept)];
	}
}

export class Rpc<A> {
	readonly #rpcId = nextRpcId++;
	readonly #codec: AddressCodec<A>;
	readonly #me: A;
	readonly #meBytes: Uint8Array;
	readonly #meKey: Key;
	readonly #set: RouteSet<Key>;
	#connections = new Map<Key, Connection>();
	#services = new Map<number, string>();
	#endpoints = new Map<string, Endpoint<A>>();
	#running = new Map<string, RunningEntry>();
	#responses = new Map<number, PendingResponse>();
	#lastRequestId = 0;
	#resources = new Map<ResourceId, { holder: Key; cleanup: Cleanup }>();
	#exportedCaps = new Map<string, ExportedCap>();
	#graceCaps = new Map<string, GraceCap>();
	#revokedCapIds = new Map<string, WireErrorTy>();
	#revokedResumeIds = new Map<string, WireErrorTy>();
	#resumeHandlers = new Map<
		number,
		{
			errorEncoders: ReadonlyMap<number, ErrorEncoder>;
			handler: ResumeCapHandler<A>;
		}
	>();
	#remoteCaps = new Map<Key, Set<RemoteCapRef>>();
	#capSyncInFlight = new Set<Key>();
	#capGraceMs: number;
	#nextCapId = 1;
	readonly __resourceIds = new ResourceIds();
	#promises = new Map<string, PromiseSlot>();
	#parked = new Map<Key, Held[]>();
	#waiters = new Map<
		Key,
		Set<{ resolve: () => void; reject: (e: Error) => void }>
	>();
	#providers: Array<
		{ name: string; priority: number; provider: PipeProvider<A> }
	> = [];
	#carriers: Array<{ name: string; rank: number; carrier: PipeCarrier<A> }> =
		[];
	#carrierAvailable = new Map<string, boolean>();
	#offeredPipes = new Map<ResourceId, OfferedPipe>();
	#pendingSessions = new Map<ResourceId, PendingSession>();
	#sessions = new Map<string, SessionEntry>();
	#broker = new Broker(bytesOf);
	#joins = new Map<string, JoinWait>();
	#localHalves = new Map<Key, PipeStream | null>();
	#brokeredSessions = new Map<string, { rendezvous: Key; id: ResourceId }>();
	#datagrams = new Map<bigint, DatagramHandler<A>>();
	#sessionConfig: SessionConfig;
	#incoming: Array<[Connection, Uint8Array, () => void]> = [];
	#indexCapacity: number;
	#options: RpcOptions<A>;
	#processing = false;
	#closed = false;
	#closeAbort = new AbortController();
	#reachability = new Set<(address: A, reachable: boolean) => void>();
	readonly #host: SessionHost;

	constructor(me: A, options: RpcOptions<A>) {
		this.#codec = options.codec;
		this.#me = me;
		this.#meBytes = this.#encodeAddress(me);
		this.#meKey = keyOf(this.#meBytes);
		this.#set = new RouteSet(
			this.#meKey,
			(neighbor, to, path) => this.#exportRoute(neighbor, to, path),
		);
		this.#services.set(internal.ID, internal.NAME);
		this.#indexCapacity = options.indexCapacity ?? CAPACITY;
		this.#capGraceMs = Math.max(0, options.capGraceMs ?? DEFAULT_CAP_GRACE_MS);
		this.#options = options;
		this.#sessionConfig = {
			...defaultSessionConfig(),
			maxFrame: 16 << 10,
			...options.sessionConfig,
		};
		this.#host = {
			isClosed: () => this.#closed,
			outboxFor: (peer) => this.#outboxFor(peer),
			carriersToOpen: (peer, hint) => this.#carriersToOpen(peer, hint),
			carrierUsable: (name, peer) => this.#carrierUsable(name, peer),
			removeSession: (key) => {
				this.#sessions.delete(key);
				this.#releaseBrokered(key);
			},
			pipeFrame: (id, fromOfferer, frame) =>
				internal.pipeFrame(id, fromOfferer, frame),
		};
	}

	setCapGraceMs(ms: number): void {
		this.#capGraceMs = Math.max(0, ms);
	}

	get me(): A {
		return this.#me;
	}

	get closed(): boolean {
		return this.#closed;
	}

	#encodeAddress(address: A): Uint8Array {
		const output = new Output();
		this.#codec.encode(address, output);
		return output.into_inner();
	}

	#decodeAddress(bytes: Uint8Array): A {
		return internal.decodeBody(bytes, (input) => this.#codec.decode(input));
	}

	#importRoute(neighbor: Key, to: Key, path: Key[]): boolean {
		const options = this.#options;
		if (options.importRoute === undefined) {
			return true;
		}
		try {
			return options.importRoute(
				this.#me,
				this.#decodeAddress(bytesOf(neighbor)),
				this.#decodeAddress(bytesOf(to)),
				path.map((k) => this.#decodeAddress(bytesOf(k))),
			);
		} catch (e) {
			log.warn('route import policy failed', e);
			return false;
		}
	}

	#exportRoute(neighbor: Key, to: Key, path: Key[]): boolean {
		const options = this.#options;
		if (options.exportRoute === undefined) {
			return true;
		}
		try {
			return options.exportRoute(
				this.#me,
				this.#decodeAddress(bytesOf(neighbor)),
				this.#decodeAddress(bytesOf(to)),
				path.map((k) => this.#decodeAddress(bytesOf(k))),
			);
		} catch (e) {
			log.warn('route export policy failed', e);
			return false;
		}
	}

	#forward(
		arrivedFrom: Key,
		sender: Key,
		receiver: Key,
		transit: Transit,
	): boolean {
		const options = this.#options;
		if (options.forward === undefined) {
			return true;
		}
		try {
			return options.forward(
				this.#me,
				this.#decodeAddress(bytesOf(arrivedFrom)),
				this.#decodeAddress(bytesOf(sender)),
				this.#decodeAddress(bytesOf(receiver)),
				transit,
			);
		} catch (e) {
			log.warn('transit policy failed', e);
			return false;
		}
	}

	remote(address: A): Remote<A> {
		return new Remote(this, address);
	}

	/** Fails if there is a link to the peer already. */
	addLink(link: Link<A>, rtt = 0): void {
		const key = this.#linkKey(link);
		if (this.#connections.has(key)) {
			throw new AlreadyConnectedError();
		}
		this.#connect(key, link.port, rtt);
	}

	/** Closes the link to the peer that is there already, if any. */
	replaceLink(link: Link<A>, rtt = 0): void {
		const key = this.#linkKey(link);
		this.#removeDirect(key);
		this.#connect(key, link.port, rtt);
	}

	#linkKey(link: Link<A>): Key {
		if (this.#closed) {
			throw new Error('rpc is closed');
		}
		const me = keyOf(this.#encodeAddress(this.#me));
		if (keyOf(this.#encodeAddress(link.me)) !== me) {
			throw new Error('the link is one of another address');
		}
		return keyOf(this.#encodeAddress(link.peer));
	}

	#connect(key: Key, port: Port, rtt: number): void {
		const connection = new Connection(
			key,
			port,
			this.#indexCapacity,
			(connection, message) => this.#enqueue(connection, message),
			(connection) => this.#connectionEnded(connection),
		);
		this.#connections.set(key, connection);
		this.#apply(this.#set.addNeighbor(key, rtt));
	}

	removeDirect(to: A): void {
		this.#removeDirect(keyOf(this.#encodeAddress(to)));
	}

	#removeDirect(key: Key): void {
		const connection = this.#connections.get(key);
		if (connection === undefined) {
			return;
		}
		this.#connections.delete(key);
		connection.close();
		this.#apply(this.#set.removeNeighbor(key));
	}

	reexport(neighbor?: A): void {
		if (this.#closed) {
			return;
		}
		this.#apply(
			this.#set.reexport(
				neighbor === undefined
					? undefined
					: keyOf(this.#encodeAddress(neighbor)),
			),
		);
	}

	onReachable(
		listener: (address: A, reachable: boolean) => void,
	): () => void {
		const entry = (address: A, reachable: boolean) =>
			listener(address, reachable);
		this.#reachability.add(entry);
		return () => {
			this.#reachability.delete(entry);
		};
	}

	#notifyReachability(changes: Array<[Key, boolean]>): void {
		if (changes.length === 0 || this.#reachability.size === 0) {
			return;
		}
		for (const [key, reachable] of changes) {
			let address: A;
			try {
				address = this.#decodeAddress(bytesOf(key));
			} catch (e) {
				log.warn('reachability of an undecodable address', e);
				continue;
			}
			for (const listener of [...this.#reachability]) {
				if (!this.#reachability.has(listener)) {
					continue;
				}
				try {
					listener(address, reachable);
				} catch (e) {
					log.warn('reachability listener failed', e);
				}
			}
		}
	}

	#connectionEnded(connection: Connection): void {
		if (this.#connections.get(connection.key) === connection) {
			this.#removeDirect(connection.key);
		}
	}

	waitForConnectionTo(address: A, opts?: WaitOptions): Promise<void> {
		const key = keyOf(this.#encodeAddress(address));
		const signal = opts?.signal;
		if (signal?.aborted) {
			return Promise.reject(signal.reason);
		}
		if (this.#set.has(key)) {
			return Promise.resolve();
		}
		if (this.#closed) {
			return Promise.reject(new Error('rpc is closed'));
		}
		return new Promise((resolve, reject) => {
			let waiters = this.#waiters.get(key);
			if (waiters === undefined) {
				waiters = new Set();
				this.#waiters.set(key, waiters);
			}
			const onAbort = () => {
				const current = this.#waiters.get(key);
				if (current?.delete(waiter)) {
					if (current.size === 0) {
						this.#waiters.delete(key);
					}
					reject(signal!.reason);
				}
			};
			const waiter = {
				resolve: () => {
					signal?.removeEventListener('abort', onAbort);
					resolve();
				},
				reject: (e: Error) => {
					signal?.removeEventListener('abort', onAbort);
					reject(e);
				},
			};
			waiters.add(waiter);
			signal?.addEventListener('abort', onAbort, { once: true });
		});
	}

	forget(address: A): void {
		const key = keyOf(this.#encodeAddress(address));
		const held = this.#parked.get(key) ?? [];
		this.#parked.delete(key);
		for (const { rid, resources } of held) {
			this.#release(resources);
			const pending = rid === undefined ? undefined : this.#responses.get(rid);
			if (pending !== undefined && pending.target === key) {
				this.#responses.delete(rid!);
				this.#failPending(pending, new ForgottenError());
			}
		}
		const waiters = this.#waiters.get(key);
		this.#waiters.delete(key);
		for (const waiter of waiters ?? []) {
			waiter.reject(new ForgottenError());
		}
	}

	#failPending(
		pending: PendingResponse,
		error: Error,
		wireError?: WireErrorTy,
	): void {
		pending.complete({ error, wireError });
	}

	registerService(id: number, name: string): void {
		const existing = this.#services.get(id);
		if (existing !== undefined && existing !== name) {
			throw new Error(
				`services ${existing} and ${name} have the same id ${hex(id)}`,
			);
		}
		this.#services.set(id, name);
	}

	#registerEndpoint(service: number, method: number, endpoint: Endpoint<A>) {
		const key = `${service}:${method}`;
		if (this.#endpoints.has(key)) {
			throw new Error(
				`endpoint ${hex(service)}/${method} is already registered`,
			);
		}
		this.#endpoints.set(key, endpoint);
	}

	registerRequest(
		service: number,
		method: number,
		cancellable: boolean,
		errorEncoders: ReadonlyMap<number, ErrorEncoder>,
		handler: RequestHandler<A>,
	): void {
		this.#registerEndpoint(service, method, {
			kind: 'request',
			cancellable,
			errorEncoders,
			handler,
		});
	}

	registerNotification(
		service: number,
		method: number,
		blocking: boolean,
		handler: NotificationHandler<A>,
	): void {
		this.#registerEndpoint(service, method, {
			kind: 'notification',
			blocking,
			handler,
		});
	}

	registerResumeCap(
		interfaceId: number,
		errorEncoders: ReadonlyMap<number, ErrorEncoder>,
		handler: ResumeCapHandler<A>,
	): void {
		if (this.#resumeHandlers.has(interfaceId)) {
			throw new Error(
				`resume handler for interface ${
					hex(interfaceId)
				} is already registered`,
			);
		}
		this.#resumeHandlers.set(interfaceId, { errorEncoders, handler });
	}

	onDatagram(channel: bigint, handler: DatagramHandler<A>): void {
		if (this.#datagrams.has(channel)) {
			throw new Error(`datagram channel ${channel} already has a handler`);
		}
		this.#datagrams.set(channel, handler);
	}

	addPipeProvider(
		name: string,
		priority: number,
		provider: PipeProvider<A>,
	): void {
		if (this.#providers.some((p) => p.name === name)) {
			throw new Error(`pipe provider ${name} is already registered`);
		}
		this.#providers.push({ name, priority, provider });
		this.#providers.sort((a, b) => b.priority - a.priority);
	}

	addPipeCarrier(name: string, rank: number, carrier: PipeCarrier<A>): void {
		if (this.#carriers.some((c) => c.name === name)) {
			throw new Error(`pipe carrier ${name} is already registered`);
		}
		this.#carriers.push({ name, rank, carrier });
	}

	setPipeCarrierAvailable(name: string, peer: A, available: boolean): void {
		const key = keyOf(this.#encodeAddress(peer));
		this.#carrierAvailable.set(`${name}\u0000${key}`, available);
		for (const entry of this.#sessions.values()) {
			if (entry.peer === key) {
				entry.shared.setUsable(name, available);
			}
		}
	}

	acceptPipeCarrier(name: string, peer: A, stream: PipeStream): void {
		const peerKey = keyOf(this.#encodeAddress(peer));
		const reader = new ByteReader(stream.readable);
		(async () => {
			let hello;
			try {
				hello = await readHello(reader);
			} catch (e) {
				log.debug(`pipe carrier ${name} sent no hello`, e);
				reader.cancel().catch(() => {});
				stream.writable.abort().catch(() => {});
				return;
			}
			const key = sessionKey(
				peerKey,
				hello.id,
				hello.from_offerer ? 'connector' : 'offerer',
			);
			const entry = this.#sessions.get(key);
			const carrier = this.#carriers.find((c) => c.name === name);
			if (entry === undefined || carrier === undefined) {
				log.debug(`pipe carrier ${name} for an unknown session`);
				reader.cancel().catch(() => {});
				stream.writable.abort().catch(() => {});
				return;
			}
			entry.shared.attach(
				name,
				carrier.rank,
				this.#carrierUsable(name, peerKey),
				stream,
				reader,
			);
		})();
	}

	close(): void {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.#closeAbort.abort(new RpcError('disconnected', 'rpc is closed'));
		const incoming = this.#incoming;
		this.#incoming = [];
		for (const [, , done] of incoming) {
			done();
		}
		for (const connection of this.#connections.values()) {
			connection.close();
		}
		this.#connections.clear();
		const responses = [...this.#responses.values()];
		this.#responses.clear();
		const closeErr = new RpcError('disconnected', 'rpc is closed');
		const closeWireErr = rpcErrorToWireError(closeErr);
		for (const pending of responses) {
			this.#failPending(pending, closeErr, closeWireErr);
		}
		for (const entry of this.#running.values()) {
			entry.controller.abort(closeErr);
		}
		this.#running.clear();
		for (const entry of [...this.#sessions.values()]) {
			entry.stop();
		}
		this.#sessions.clear();
		for (
			const id of [
				...this.#offeredPipes.keys(),
				...this.#pendingSessions.keys(),
			]
		) {
			this.#forgetPipe(id);
		}
		const joins = [...this.#joins.values()];
		this.#joins.clear();
		for (const wait of joins) {
			wait.reject(new Error('rpc is closed'));
		}
		for (const half of this.#localHalves.values()) {
			if (half !== null) {
				closeStream(half);
			}
		}
		this.#localHalves.clear();
		this.#brokeredSessions.clear();
		for (const waiters of this.#waiters.values()) {
			for (const waiter of waiters) {
				waiter.reject(new Error('rpc is closed'));
			}
		}
		this.#waiters.clear();
		this.#parked.clear();
		const resources = [...this.#resources.values()];
		this.#resources.clear();
		for (const { cleanup } of resources) {
			cleanup();
		}
		const exportedCaps = [...this.#exportedCaps.values()];
		this.#exportedCaps.clear();
		for (const entry of exportedCaps) {
			entry.unhookControl?.();
			entry.server.onRelease?.();
		}
		const graceCaps = [...this.#graceCaps.values()];
		this.#graceCaps.clear();
		for (const grace of graceCaps) {
			clearTimeout(grace.timer);
			grace.unhookControl?.();
			grace.server.onRelease?.();
		}
		this.#revokedCapIds.clear();
		this.#revokedResumeIds.clear();
		this.#capSyncInFlight.clear();
		for (const set of this.#remoteCaps.values()) {
			for (const ref of set) {
				ref.markRevoked({
					kind: 'failure',
					value: { kind: 'revoked', value: 'rpc is closed' },
				});
			}
		}
		this.#remoteCaps.clear();
		const promises = [...this.#promises.values()];
		this.#promises.clear();
		for (const slot of promises) {
			this.#cleanupPromiseSlot(slot, brokenWireError('rpc is closed'));
		}
	}

	[Symbol.dispose](): void {
		this.close();
	}

	__capEncodeHost(toKey: Key): CapEncodeHost {
		return {
			rpcId: this.#rpcId,
			peerKey: toKey,
			exportCap: (server, raw, control, ownerCap) =>
				this.#exportCap(toKey, server, raw, control ?? null, ownerCap ?? null),
			registerPipeOwnerCap: (id, ownerCap) =>
				this.#registerPipeOwnerCap(toKey, id, ownerCap),
		};
	}

	#capDecodeHost(fromKey: Key, fromBytes: Uint8Array): CapDecodeHost {
		return {
			adoptSenderHosted: (id) =>
				this.#adoptRemoteCap(fromKey, fromBytes, id, false, 0, null),
			adoptResumable: (id, interfaceId, resumeId) =>
				this.#adoptRemoteCap(
					fromKey,
					fromBytes,
					id,
					true,
					interfaceId,
					resumeId,
				),
			resolveReceiverHosted: (id) => {
				const entry = this.#exportedCaps.get(`${fromKey}:${id}`);
				if (entry === undefined) {
					const tombstone = this.#revokedCapIds.get(`${fromKey}:${id}`);
					if (tombstone !== undefined) {
						return CapHandle.__brokenError(tombstone);
					}
					return CapHandle.__broken('unknown receiver-hosted capability');
				}
				return CapHandle.local(
					entry.server,
					entry.raw,
					entry.control ?? undefined,
				);
			},
			resolveIncomingPromise: (rid, path) =>
				this.#resolveIncomingPromise(fromKey, rid, path),
		};
	}

	#adoptRemoteCap(
		fromKey: Key,
		fromBytes: Uint8Array,
		id: CapId,
		resumable: boolean,
		interfaceId: number,
		resumeId: Uint8Array | null,
	): CapHandle {
		const ref = new RemoteCapRef(
			this.#capPeer(fromKey, fromBytes),
			id,
			resumable,
			interfaceId,
			resumeId,
		);
		let set = this.#remoteCaps.get(fromKey);
		if (set === undefined) {
			set = new Set();
			this.#remoteCaps.set(fromKey, set);
		}
		set.add(ref);
		return CapHandle.__remoteRef(ref);
	}

	#unregisterRemoteCap(peerKey: Key, ref: RemoteCapRef): void {
		const set = this.#remoteCaps.get(peerKey);
		if (set !== undefined) {
			set.delete(ref);
			if (set.size === 0) {
				this.#remoteCaps.delete(peerKey);
			}
		}
	}

	#registerPipeOwnerCap(
		holder: Key,
		pipeId: ResourceId,
		ownerCap: CapId,
	): void {
		const entry = this.#exportedCaps.get(`${holder}:${ownerCap}`);
		if (entry !== undefined) {
			entry.scopedPipes.add(pipeId);
		}
	}

	#resetPipeForCap(holder: Key, pipeId: ResourceId, reason: string): void {
		const offered = this.#offeredPipes.get(pipeId);
		if (offered !== undefined && offered.peer === holder) {
			this.#offeredPipes.delete(pipeId);
			offered.outcome.push({ kind: 'failed', error: reason });
			offered.outcome.close();
		}
		const pending = this.#pendingSessions.get(pipeId);
		if (pending !== undefined && pending.peer === holder) {
			this.#pendingSessions.delete(pipeId);
		}
		for (const role of ['offerer', 'connector'] as const) {
			const sKey = sessionKey(holder, pipeId, role);
			const session = this.#sessions.get(sKey);
			if (session !== undefined) {
				session.shared.update((s) => s.session.reset(reason));
			}
		}
	}

	#allocCapId(holder: Key): CapId {
		while (true) {
			const id = this.#nextCapId as CapId;
			this.#nextCapId = (this.#nextCapId + 1) >>> 0;
			if (this.#nextCapId === 0) {
				this.#nextCapId = 1;
			}
			const key = `${holder}:${id}`;
			if (!this.#exportedCaps.has(key)) {
				return id;
			}
		}
	}

	#exportCap(
		holder: Key,
		server: DynCapServer,
		raw: unknown,
		control: RawCapControl | null = null,
		ownerCap: CapId | null = null,
		explicitResumeId: Uint8Array | null = null,
	): {
		id: CapId;
		resumable?: { interfaceId: number; resumeId: Uint8Array };
		rollback: Cleanup;
	} {
		const id = this.#allocCapId(holder);
		const key = `${holder}:${id}`;
		const isStreamCap = server.interfaceId === STREAM_INTERFACE_ID;
		const effectiveOwner = isStreamCap ? ownerCap : null;
		const isResumable = server.isResumable === true;
		let resumeId: Uint8Array | null = null;
		let resumeKey: string | null = null;
		if (isResumable) {
			if (explicitResumeId !== null) {
				resumeId = explicitResumeId;
			} else {
				const custom = server.resumeId?.();
				if (custom !== undefined) {
					resumeId = custom;
				} else {
					const buf = new Uint8Array(16);
					crypto.getRandomValues(buf);
					resumeId = buf;
				}
			}
			resumeKey = resumeKeyOf(holder, server.interfaceId, resumeId);
			this.#revokedResumeIds.delete(resumeKey);
		}
		const entry: ExportedCap = {
			holder,
			id,
			refCount: 1,
			server,
			raw,
			control,
			unhookControl: null,
			ownerCap: effectiveOwner,
			resumable: isResumable,
			interfaceId: server.interfaceId,
			resumeId,
			resumeKey,
			scopedRequests: new Set(),
			scopedChildCaps: new Set(),
			scopedPipes: new Set(),
		};
		this.#exportedCaps.set(key, entry);
		if (effectiveOwner !== null) {
			const parent = this.#exportedCaps.get(`${holder}:${effectiveOwner}`);
			parent?.scopedChildCaps.add(id);
		}
		if (control !== null) {
			const alreadyRevoked = control.revokedError();
			if (alreadyRevoked !== null) {
				queueMicrotask(() => {
					this.#revokeExportedCap(holder, id, resumeKey, alreadyRevoked);
				});
			} else {
				entry.unhookControl = control.addHook((reason) => {
					this.#revokeExportedCap(holder, id, resumeKey, reason);
				});
			}
		}
		return {
			id,
			resumable: isResumable && resumeId !== null
				? { interfaceId: server.interfaceId, resumeId }
				: undefined,
			rollback: () => {
				if (this.#exportedCaps.get(key) === entry) {
					entry.unhookControl?.();
					if (effectiveOwner !== null) {
						this.#exportedCaps.get(`${holder}:${effectiveOwner}`)
							?.scopedChildCaps.delete(id);
					}
					this.#exportedCaps.delete(key);
				}
			},
		};
	}

	#teardownExportedCap(
		holder: Key,
		id: CapId,
		revokeReason: WireErrorTy | null,
	): void {
		const key = `${holder}:${id}`;
		const entry = this.#exportedCaps.get(key);
		if (entry === undefined) {
			return;
		}
		this.#exportedCaps.delete(key);
		entry.unhookControl?.();
		entry.unhookControl = null;
		if (entry.ownerCap !== null) {
			this.#exportedCaps.get(`${holder}:${entry.ownerCap}`)
				?.scopedChildCaps.delete(id);
		}
		if (revokeReason !== null) {
			recordTombstone(this.#revokedCapIds, key, revokeReason);
			if (entry.resumeKey !== null) {
				recordTombstone(this.#revokedResumeIds, entry.resumeKey, revokeReason);
			}
			if (!this.#closed) {
				this.#deliver(holder, internal.capRevoke(id, revokeReason));
			}
		}
		const pipeReason = revokeReason === null
			? 'capability released'
			: revokeReason.kind === 'failure' && revokeReason.value.kind === 'revoked'
			? revokeReason.value.value
			: 'capability revoked';
		const abortErr = revokeReason === null
			? new RpcError('cancelled', 'capability released')
			: new RpcError('revoked', pipeReason);
		for (const runKey of [...entry.scopedRequests]) {
			const running = this.#running.get(runKey);
			if (running !== undefined) {
				this.#running.delete(runKey);
				running.controller.abort(abortErr);
				if (revokeReason !== null && !this.#closed) {
					const lane = internal.responseLane(
						this.#meKey,
						holder,
						running.rid,
						running.bulk,
						id,
					);
					this.#deliver(
						holder,
						internal.responseWireError(running.rid, revokeReason, running.bulk),
						{ lane },
					);
					if (running.trackPromise) {
						this.#failPromiseSlot(holder, running.rid, revokeReason);
					}
				} else {
					if (!this.#closed) {
						const lane = internal.responseLane(
							this.#meKey,
							holder,
							running.rid,
							running.bulk,
							id,
						);
						this.#deliver(
							holder,
							internal.responseFailed(
								running.rid,
								{ kind: 'cancelled' },
								running.bulk,
							),
							{ lane },
						);
					}
					if (running.trackPromise) {
						this.#failPromiseSlot(
							holder,
							running.rid,
							{ kind: 'failure', value: { kind: 'cancelled' } },
						);
					}
				}
			}
		}
		entry.scopedRequests.clear();
		for (const childId of [...entry.scopedChildCaps]) {
			this.#teardownExportedCap(holder, childId, revokeReason);
		}
		entry.scopedChildCaps.clear();
		for (const pipeId of [...entry.scopedPipes]) {
			this.#resetPipeForCap(holder, pipeId, pipeReason);
		}
		entry.scopedPipes.clear();
		if (revokeReason !== null && entry.server.onRevoke !== undefined) {
			entry.server.onRevoke(revokeReason);
		} else {
			entry.server.onRelease?.();
		}
	}

	#revokeExportedCap(
		holder: Key,
		id: CapId,
		resumeKey: string | null,
		reason: WireErrorTy,
	): void {
		const key = `${holder}:${id}`;
		if (this.#exportedCaps.has(key)) {
			this.#teardownExportedCap(holder, id, reason);
			return;
		}
		if (resumeKey !== null) {
			for (const entry of [...this.#exportedCaps.values()]) {
				if (entry.holder === holder && entry.resumeKey === resumeKey) {
					this.#teardownExportedCap(holder, entry.id, reason);
					return;
				}
			}
			const grace = this.#graceCaps.get(resumeKey);
			if (grace !== undefined) {
				clearTimeout(grace.timer);
				this.#graceCaps.delete(resumeKey);
				grace.unhookControl?.();
				recordTombstone(this.#revokedResumeIds, resumeKey, reason);
				const pipeReason = reason.kind === 'failure' &&
						reason.value.kind === 'revoked'
					? reason.value.value
					: 'capability revoked';
				for (const pipeId of [...grace.scopedPipes]) {
					this.#resetPipeForCap(holder, pipeId, pipeReason);
				}
				grace.scopedPipes.clear();
				grace.server.onRelease?.();
				return;
			}
			recordTombstone(this.#revokedResumeIds, resumeKey, reason);
		}
	}

	#resolveIncomingPromise(
		callerKey: Key,
		rid: number,
		path: number[],
	): CapHandle {
		const slot = this.#promises.get(`${callerKey}:${rid}`);
		if (slot === undefined) {
			return CapHandle.__broken('unknown or finished promise');
		}
		if (slot.kind === 'pending') {
			const state = new IncomingPromiseState();
			slot.argWaiters.push([path, state]);
			return CapHandle.__incomingPromise(state);
		}
		if (slot.kind === 'resolved') {
			const handle = slot.caps.get(pathKey(path));
			return handle !== undefined
				? handle.retain()
				: CapHandle.__broken('missing capability at promise path');
		}
		return CapHandle.__brokenError(slot.error);
	}

	#capPeer(toKey: Key, toBytes: Uint8Array): CapPeer {
		return {
			rpcId: this.#rpcId,
			peerKey: toKey,
			peerBytes: toBytes,
			releaseCap: (id, count) => {
				if (!this.#closed) {
					this.#deliver(toKey, internal.capRelease(id, count));
				}
			},
			unregisterRemoteCap: (ref) => {
				this.#unregisterRemoteCap(toKey, ref);
			},
			finishPromise: (rid) => {
				if (!this.#closed) {
					this.#deliver(toKey, internal.finishPromise(rid));
				}
			},
			requestOnTarget: (
				target,
				method,
				serialize,
				deserialize,
				errorDecoders,
				signal,
				afterDeliver,
				bulk,
			) =>
				this.#requestOnTarget(
					toKey,
					toBytes,
					target,
					method,
					serialize,
					deserialize,
					errorDecoders,
					signal,
					afterDeliver,
					bulk,
				),
			requestPipelinedOnTarget: (
				target,
				method,
				serialize,
				deserialize,
				errorDecoders,
				extractCaps,
				signal,
				afterDeliver,
				bulk,
			) =>
				this.#requestPipelinedOnTarget(
					toKey,
					toBytes,
					target,
					method,
					serialize,
					deserialize,
					errorDecoders,
					extractCaps,
					signal,
					afterDeliver,
					bulk,
				),
			notifyOnTarget: (target, method, serialize, afterDeliver, bulk) => {
				this.#notifyOnTarget(
					toKey,
					toBytes,
					target,
					method,
					serialize,
					afterDeliver,
					bulk,
				);
			},
			proxyRequestRaw: (
				target,
				method,
				body,
				trackPromise,
				signal,
				afterDeliver,
				bulk,
			) =>
				this.#proxyRequestRaw(
					toKey,
					target,
					method,
					body,
					trackPromise,
					signal,
					afterDeliver,
					bulk,
				),
			proxyNotifyRaw: (target, method, body, afterDeliver, bulk) => {
				this.#proxyNotifyRaw(
					toKey,
					target,
					method,
					body,
					afterDeliver,
					bulk,
				);
			},
		};
	}

	__decodeFrom<T>(
		fromKey: Key,
		fromBytes: Uint8Array,
		body: Uint8Array,
		deserialize: (input: DecodeInput) => T,
	): T {
		return new DecodeInput(
			body,
			this.#makeDrop(fromKey),
			this.#pipeHost(fromKey, fromBytes),
			this.#capDecodeHost(fromKey, fromBytes),
		).decode(deserialize);
	}

	#startPumps(pumps: Pump[], signal: AbortSignal): void {
		for (const pump of pumps) {
			pump(signal).catch((e) => {
				log.debug('input stream pump ended with error', e);
			});
		}
	}

	__request<T>(
		to: A,
		service: number,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		signal?: AbortSignal,
		bulk = false,
	): Promise<T> {
		const toBytes = this.#encodeAddress(to);
		const toKey = keyOf(toBytes);
		return this.#requestOnTarget(
			toKey,
			toBytes,
			{ kind: 'service', value: service },
			method,
			serialize,
			deserialize,
			errorDecoders,
			signal,
			undefined,
			bulk,
		);
	}

	__requestPipelined<T>(
		to: A,
		service: number,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		extractCaps: (
			value: T,
			resolve: (path: number[], handle: CapHandle) => void,
		) => void,
		signal?: AbortSignal,
		bulk = false,
	): CapPromise<T> {
		const toBytes = this.#encodeAddress(to);
		const toKey = keyOf(toBytes);
		return this.#requestPipelinedOnTarget(
			toKey,
			toBytes,
			{ kind: 'service', value: service },
			method,
			serialize,
			deserialize,
			errorDecoders,
			extractCaps,
			signal,
			undefined,
			bulk,
		);
	}

	async __resumeCap(
		to: A,
		interfaceId: number,
		resumeId: Uint8Array,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
	): Promise<CapHandle> {
		if (this.#closed) {
			throw new RpcError('disconnected', 'rpc is closed');
		}
		const toBytes = this.#encodeAddress(to);
		const toKey = keyOf(toBytes);
		const statuses = await this.#sendCapSync(toKey, [
			{ interface_id: interfaceId, resume_id: resumeId },
		]);
		const status = statuses[0];
		if (status === undefined) {
			throw new RpcError('protocol', 'empty cap_sync response');
		}
		if (status.kind === 'dead') {
			throw wireErrorToError(status.value, errorDecoders);
		}
		return this.#adoptRemoteCap(
			toKey,
			toBytes,
			status.value,
			true,
			interfaceId,
			resumeId,
		);
	}

	#sendCapSync(
		toKey: Key,
		entries: CapSyncEntry.Ty[],
	): Promise<CapSyncStatus.Ty[]> {
		if (this.#closed) {
			return Promise.reject(new RpcError('disconnected', 'rpc is closed'));
		}
		const id = this.#nextRequestId();
		return new Promise<CapSyncStatus.Ty[]>((resolve, reject) => {
			this.#responses.set(id, {
				target: toKey,
				errorDecoders: EMPTY_DECODERS,
				complete: (result) => {
					if ('error' in result) {
						reject(result.error);
						return;
					}
					try {
						resolve(internal.decodeCapSyncResponse(result.ok));
					} catch (e) {
						reject(new RpcError('decode', errorMessage(e), { cause: e }));
					}
				},
			});
			this.#deliver(toKey, internal.capSync(id, entries), { rid: id });
		});
	}

	#requestOnTarget<T>(
		toKey: Key,
		toBytes: Uint8Array,
		target: CallTarget,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		signal?: AbortSignal,
		afterDeliver?: () => void,
		bulk = false,
	): Promise<T> {
		if (this.#closed) {
			afterDeliver?.();
			return Promise.reject(new RpcError('disconnected', 'rpc is closed'));
		}
		if (signal?.aborted) {
			afterDeliver?.();
			return Promise.reject(signal.reason);
		}
		let encoded: Encoded;
		try {
			encoded = encodeWith(
				toBytes,
				serialize,
				(hint) => this.pipePair(hint),
				this.__capEncodeHost(toKey),
				this.__resourceIds,
			);
		} catch (e) {
			afterDeliver?.();
			return Promise.reject(
				new RpcError('encode', errorMessage(e), { cause: e }),
			);
		}
		const id = this.#nextRequestId();
		const pumpAbort = new AbortController();
		return new Promise<T>((resolve, reject) => {
			const onAbort = () => {
				if (this.#responses.delete(id)) {
					pumpAbort.abort();
					const held = this.#unpark(toKey, id);
					if (held !== undefined) {
						this.#release(held.resources);
					} else {
						this.#deliver(toKey, internal.cancelRequest(id));
					}
					reject(signal!.reason);
				}
			};
			this.#responses.set(id, {
				target: toKey,
				errorDecoders,
				complete: (result) => {
					signal?.removeEventListener('abort', onAbort);
					pumpAbort.abort();
					if ('error' in result) {
						reject(result.error);
						return;
					}
					try {
						resolve(this.__decodeFrom(toKey, toBytes, result.ok, deserialize));
					} catch (e) {
						reject(new RpcError('decode', errorMessage(e), { cause: e }));
					}
				},
			});
			signal?.addEventListener('abort', onAbort, { once: true });
			const message = internal.request(target, method, id, encoded.body, bulk);
			const lane = internal.requestLane(this.#meKey, toKey, target, bulk);
			this.#registerResources(toKey, encoded.parked);
			this.#startPumps(encoded.pumps, pumpAbort.signal);
			this.#deliver(toKey, message, {
				lane,
				rid: id,
				resources: encoded.parked,
			});
			runAfterSend(encoded, afterDeliver);
		});
	}

	#requestPipelinedOnTarget<T>(
		toKey: Key,
		toBytes: Uint8Array,
		target: CallTarget,
		method: number,
		serialize: (output: EncodeOutput) => void,
		deserialize: (input: DecodeInput) => T,
		errorDecoders: ReadonlyMap<number, ErrorDecoder> = EMPTY_DECODERS,
		extractCaps: (
			value: T,
			resolve: (path: number[], handle: CapHandle) => void,
		) => void,
		signal?: AbortSignal,
		afterDeliver?: () => void,
		bulk = false,
	): CapPromise<T> {
		if (this.#closed) {
			afterDeliver?.();
			return CapPromise.failed(new RpcError('disconnected', 'rpc is closed'));
		}
		if (signal?.aborted) {
			afterDeliver?.();
			const reason = signal.reason instanceof Error
				? signal.reason
				: new RpcError('cancelled', String(signal.reason ?? 'cancelled'));
			return CapPromise.failed(reason);
		}
		let encoded: Encoded;
		try {
			encoded = encodeWith(
				toBytes,
				serialize,
				(hint) => this.pipePair(hint),
				this.__capEncodeHost(toKey),
				this.__resourceIds,
			);
		} catch (e) {
			afterDeliver?.();
			return CapPromise.failed(
				new RpcError('encode', errorMessage(e), { cause: e }),
			);
		}
		const id = this.#nextRequestId();
		const peer = this.#capPeer(toKey, toBytes);
		const pumpAbort = new AbortController();
		return CapPromise.__create<T>(peer, id, (anchor) => {
			return new Promise<T>((resolve, reject) => {
				const onAbort = () => {
					if (this.#responses.delete(id)) {
						pumpAbort.abort();
						const held = this.#unpark(toKey, id);
						if (held !== undefined) {
							this.#release(held.resources);
						} else {
							this.#deliver(toKey, internal.cancelRequest(id));
						}
						anchor.fail({
							kind: 'failure',
							value: { kind: 'cancelled' },
						});
						reject(signal!.reason);
					}
				};
				this.#responses.set(id, {
					target: toKey,
					errorDecoders,
					complete: (result) => {
						signal?.removeEventListener('abort', onAbort);
						pumpAbort.abort();
						if ('error' in result) {
							anchor.fail(
								result.wireError ??
									errorToWireError(result.error, new Map()),
							);
							reject(result.error);
							return;
						}
						try {
							const value = this.__decodeFrom(
								toKey,
								toBytes,
								result.ok,
								deserialize,
							);
							const caps = new Map<string, CapHandle>();
							extractCaps(value, (p, h) => {
								caps.set(pathKey(p), h);
							});
							anchor.resolve(caps);
							resolve(value);
						} catch (e) {
							const err = new RpcError('decode', errorMessage(e), { cause: e });
							anchor.fail(err.message);
							reject(err);
						}
					},
				});
				signal?.addEventListener('abort', onAbort, { once: true });
				const message = internal.request(
					target,
					method,
					id,
					encoded.body,
					bulk,
					true,
				);
				const lane = internal.requestLane(this.#meKey, toKey, target, bulk);
				this.#registerResources(toKey, encoded.parked);
				this.#startPumps(encoded.pumps, pumpAbort.signal);
				this.#deliver(toKey, message, {
					lane,
					rid: id,
					resources: encoded.parked,
				});
				runAfterSend(encoded, afterDeliver);
			});
		});
	}

	__notify(
		to: A,
		service: number,
		method: number,
		serialize: (output: EncodeOutput) => void,
		bulk = false,
	): void {
		const toBytes = this.#encodeAddress(to);
		const toKey = keyOf(toBytes);
		this.#notifyOnTarget(
			toKey,
			toBytes,
			{ kind: 'service', value: service },
			method,
			serialize,
			undefined,
			bulk,
		);
	}

	#notifyOnTarget(
		toKey: Key,
		toBytes: Uint8Array,
		target: CallTarget,
		method: number,
		serialize: (output: EncodeOutput) => void,
		afterDeliver?: () => void,
		bulk = false,
	): void {
		if (this.#closed) {
			afterDeliver?.();
			throw new RpcError('disconnected', 'rpc is closed');
		}
		let encoded: Encoded;
		try {
			encoded = encodeWith(
				toBytes,
				serialize,
				(hint) => this.pipePair(hint),
				this.__capEncodeHost(toKey),
				this.__resourceIds,
			);
		} catch (e) {
			afterDeliver?.();
			throw e;
		}
		const message = internal.request(target, method, null, encoded.body, bulk);
		const lane = internal.requestLane(this.#meKey, toKey, target, bulk);
		this.#registerResources(toKey, encoded.parked);
		this.#startPumps(encoded.pumps, this.#closeAbort.signal);
		this.#deliver(toKey, message, { lane, resources: encoded.parked });
		runAfterSend(encoded, afterDeliver);
	}

	#proxyRequestRaw(
		toKey: Key,
		target: CallTarget,
		method: number,
		body: Uint8Array,
		trackPromise: boolean,
		signal?: AbortSignal,
		afterDeliver?: () => void,
		bulk = false,
	): Promise<Uint8Array> {
		if (this.#closed) {
			afterDeliver?.();
			return Promise.reject(new RpcError('disconnected', 'rpc is closed'));
		}
		if (signal?.aborted) {
			afterDeliver?.();
			return Promise.reject(signal.reason);
		}
		const id = this.#nextRequestId();
		return new Promise<Uint8Array>((resolve, reject) => {
			const onAbort = () => {
				if (this.#responses.delete(id)) {
					const held = this.#unpark(toKey, id);
					if (held !== undefined) {
						this.#release(held.resources);
					} else {
						this.#deliver(toKey, internal.cancelRequest(id));
					}
					reject(signal!.reason);
				}
			};
			this.#responses.set(id, {
				target: toKey,
				raw: true,
				errorDecoders: EMPTY_DECODERS,
				complete: (result) => {
					signal?.removeEventListener('abort', onAbort);
					if ('error' in result) {
						reject(result.error);
						return;
					}
					resolve(result.ok);
				},
			});
			signal?.addEventListener('abort', onAbort, { once: true });
			const message = internal.request(
				target,
				method,
				id,
				body,
				bulk,
				trackPromise,
			);
			const lane = internal.requestLane(this.#meKey, toKey, target, bulk);
			this.#deliver(toKey, message, { lane, rid: id });
			afterDeliver?.();
		});
	}

	#proxyNotifyRaw(
		toKey: Key,
		target: CallTarget,
		method: number,
		body: Uint8Array,
		afterDeliver?: () => void,
		bulk = false,
	): void {
		if (this.#closed) {
			afterDeliver?.();
			return;
		}
		const message = internal.request(target, method, null, body, bulk);
		const lane = internal.requestLane(this.#meKey, toKey, target, bulk);
		this.#deliver(toKey, message, { lane });
		afterDeliver?.();
	}

	__datagram(to: A, channel: bigint, payload: Uint8Array): boolean {
		const toKey = keyOf(this.#encodeAddress(to));
		const outbox = this.#outboxFor(toKey);
		if (outbox === null) {
			return false;
		}
		return outbox.tryRouteBulk(
			internal.datagramFlow(this.#meKey, toKey),
			internal.datagramMessage(channel, payload),
			local(toKey),
		) === 'pushed';
	}

	async __pipe(to: A, hint: string): Promise<[Pipe, PipeAccept]> {
		if (this.#closed) {
			throw new Error('rpc is closed');
		}
		const toBytes = this.#encodeAddress(to);
		const toKey = keyOf(toBytes);
		let chosen:
			| [string, { ticket: Uint8Array; accept: Promise<PipeStream> }]
			| null = null;
		for (const { name, provider } of [...this.#providers]) {
			if (provider.offer === undefined) {
				continue;
			}
			try {
				const offer = await provider.offer(to, hint);
				if (offer !== null) {
					chosen = [name, offer];
					break;
				}
			} catch (e) {
				log.warn(`pipe provider ${name} could not offer a pipe`, to, e);
			}
		}
		const id = this.__resourceIds.next();
		const outcome = new AsyncQueue<Outcome>();
		let acceptSession!: (stream: PipeStream) => void;
		let abandonSession!: (e: Error) => void;
		const session = new Promise<PipeStream>((resolve, reject) => {
			acceptSession = resolve;
			abandonSession = reject;
		});
		session.catch(() => {});
		this.#offeredPipes.set(id, { peer: toKey, outcome });
		this.#pendingSessions.set(id, {
			peer: toKey,
			hint,
			accept: acceptSession,
		});
		const forget = () => {
			const abandoned = this.#forgetPipe(id);
			if (abandoned) {
				abandonSession(new Error('pipe session abandoned'));
			}
		};
		const tickets: Array<[string, Uint8Array]> = [];
		const accepts: Array<[string, Promise<PipeStream>]> = [];
		if (chosen !== null) {
			tickets.push([chosen[0], chosen[1].ticket]);
			accepts.push([chosen[0], chosen[1].accept]);
		}
		tickets.push([SESSION, EMPTY]);
		accepts.push([SESSION, session]);
		return [
			Pipe.offered(id, toBytes, hint, tickets, forget),
			new PipeAccept(accepts, outcome, forget),
		];
	}

	pipePair(hint: string): [Pipe, Pipe] {
		if (this.#closed) {
			throw new Error('rpc is closed');
		}
		const token = newToken();
		this.#broker.create(token);
		const host = this.#pipeHost(this.#meKey, this.#meBytes);
		const end = (offerer: boolean) =>
			Pipe.end(
				encodeTicket({ rendezvous: this.#meBytes, token, offerer }),
				hint,
				host,
			);
		return [end(true), end(false)];
	}

	uniPipePair(hint: string): [PipeWriter, PipeReader] {
		const [w, r] = this.pipePair(hint);
		return [PipeWriter.__fromPipe(w), PipeReader.__fromPipe(r)];
	}

	get __rendezvousEmpty(): boolean {
		return this.#broker.isEmpty && this.#joins.size === 0 &&
			this.#localHalves.size === 0 && this.#brokeredSessions.size === 0;
	}

	#rendezvousSend(to: Key, message: Message): void {
		if (to === this.#meKey) {
			this.#rendezvous(to, message);
		} else {
			this.#deliver(to, internal.rendezvous(message));
		}
	}

	#rendezvousAll(out: Outgoing): void {
		for (const [to, message] of out) {
			this.#rendezvousSend(to, message);
		}
	}

	#rendezvous(source: Key, message: Message): void {
		switch (message.kind) {
			case 'join':
				this.#rendezvousAll(
					this.#broker.join(source, message.token, message.offerer),
				);
				return;
			case 'offer':
				this.#rendezvousAll(
					this.#broker.offer(source, message.token, message.handle),
				);
				return;
			case 'leave':
				this.#rendezvousAll(
					this.#broker.leave(source, message.token, message.offerer),
				);
				return;
			case 'release':
				return;
			case 'joined': {
				const key = joinKey(message.token, message.offerer);
				const token = keyOf(message.token);
				const local = keyOf(message.peer) === this.#meKey;
				const wait = this.#joins.get(key);
				if (wait === undefined || wait.rendezvous !== source) {
					log.debug('a joined pipe end is not waiting here');
					if (local) {
						const half = this.#localHalves.get(token);
						if (half === undefined) {
							this.#localHalves.set(token, null);
						} else {
							this.#localHalves.delete(token);
							if (half !== null) {
								closeStream(half);
							}
						}
					} else if (message.handle !== null) {
						this.#refuseOffer(keyOf(message.peer), message.handle.id);
					}
					return;
				}
				this.#joins.delete(key);
				if (!local) {
					wait.resolve({
						kind: 'peer',
						peer: message.peer,
						handle: message.handle,
					});
					return;
				}
				const half = this.#localHalves.get(token);
				if (half === undefined) {
					const [ours, theirs] = duplexPair();
					this.#localHalves.set(token, theirs);
					wait.resolve({ kind: 'local', stream: ours });
					return;
				}
				this.#localHalves.delete(token);
				if (half === null) {
					const [ours, theirs] = duplexPair();
					closeStream(theirs);
					wait.resolve({ kind: 'local', stream: ours });
				} else {
					wait.resolve({ kind: 'local', stream: half });
				}
				return;
			}
			case 'join_failed': {
				const key = joinKey(message.token, message.offerer);
				const wait = this.#joins.get(key);
				if (wait !== undefined && wait.rendezvous === source) {
					this.#joins.delete(key);
					wait.reject(new Error(message.error));
				}
				return;
			}
		}
	}

	#releaseBrokered(key: string): void {
		const brokered = this.#brokeredSessions.get(key);
		if (brokered === undefined || this.#sessions.has(key)) {
			return;
		}
		this.#brokeredSessions.delete(key);
		if (!this.#closed) {
			this.#rendezvousSend(brokered.rendezvous, {
				kind: 'release',
				id: brokered.id,
			});
		}
	}

	#refuseOffer(peer: Key, id: ResourceId): void {
		this.#deliver(
			peer,
			internal.pipeFailed(id, 'the other end of the pipe stopped connecting'),
		);
	}

	async #join(
		ticketBytes: Uint8Array,
		hint: string,
		signal?: AbortSignal,
	): Promise<PipeStream> {
		if (this.#closed) {
			throw new Error('rpc is closed');
		}
		signal?.throwIfAborted();
		const ticket = decodeTicket(ticketBytes);
		const rendezvous = keyOf(ticket.rendezvous);
		const key = joinKey(ticket.token, ticket.offerer);
		if (this.#joins.has(key)) {
			throw new Error('this pipe end is already connecting');
		}
		const leave = () =>
			this.#rendezvousSend(rendezvous, {
				kind: 'leave',
				token: ticket.token,
				offerer: ticket.offerer,
			});
		const joined = await new Promise<Joined>((resolve, reject) => {
			const onAbort = () => {
				if (this.#joins.get(key) !== wait) {
					return;
				}
				this.#joins.delete(key);
				leave();
				reject(signal!.reason);
			};
			const wait: JoinWait = {
				rendezvous,
				resolve: (joined) => {
					signal?.removeEventListener('abort', onAbort);
					resolve(joined);
				},
				reject: (e) => {
					signal?.removeEventListener('abort', onAbort);
					reject(e);
				},
			};
			this.#joins.set(key, wait);
			signal?.addEventListener('abort', onAbort, { once: true });
			this.#rendezvousSend(rendezvous, {
				kind: 'join',
				token: ticket.token,
				offerer: ticket.offerer,
			});
		});
		if (signal?.aborted) {
			if (joined.kind === 'local') {
				closeStream(joined.stream);
			} else if (joined.handle !== null) {
				this.#refuseOffer(keyOf(joined.peer), joined.handle.id);
			}
			leave();
			throw signal.reason;
		}
		if (joined.kind === 'local') {
			return joined.stream;
		}
		const peerKey = keyOf(joined.peer);
		if (joined.handle !== null) {
			const { id, candidates } = joined.handle;
			return await Pipe.received(
				id,
				hint,
				candidates,
				this.#pipeHost(peerKey, joined.peer),
			).connect(signal);
		}
		let offered: [Pipe, PipeAccept];
		try {
			offered = await abortable(
				this.__pipe(this.#decodeAddress(joined.peer), hint),
				signal,
				([, accept]) => accept.dispose(),
			);
		} catch (e) {
			leave();
			throw e;
		}
		const [pipe, accept] = offered;
		if (signal?.aborted) {
			accept.dispose();
			leave();
			throw signal.reason;
		}
		const handle = Pipe.takeOffer(pipe);
		const session = sessionKey(peerKey, handle.id, 'offerer');
		this.#brokeredSessions.set(session, { rendezvous, id: handle.id });
		this.#rendezvousSend(rendezvous, {
			kind: 'offer',
			token: ticket.token,
			handle,
		});
		const abortAccept = () => accept.dispose();
		signal?.addEventListener('abort', abortAccept, { once: true });
		try {
			return await accept.accept();
		} catch (e) {
			throw signal?.aborted ? signal.reason : e;
		} finally {
			signal?.removeEventListener('abort', abortAccept);
			this.#releaseBrokered(session);
		}
	}

	#forgetPipe(id: ResourceId): boolean {
		this.#offeredPipes.get(id)?.outcome.close();
		this.#offeredPipes.delete(id);
		return this.#pendingSessions.delete(id);
	}

	#makeDrop(ownerKey: Key): (id: ResourceId) => Cleanup {
		return (id) => () => {
			if (this.#closed) {
				return;
			}
			this.#deliver(ownerKey, internal.resourceDropped(id));
		};
	}

	#pipeHost(peerKey: Key, peerBytes: Uint8Array): PipeHost {
		return {
			connect: (id, provider, ticket, hint) => {
				if (this.#closed) {
					return null;
				}
				if (provider === SESSION) {
					const shared = this.#startSession(
						peerKey,
						id,
						'connector',
						hint,
						null,
					);
					return Promise.resolve(shared.stream());
				}
				const found = this.#providers.find((p) => p.name === provider);
				if (found?.provider.connect === undefined) {
					return null;
				}
				return found.provider.connect(
					this.#decodeAddress(peerBytes),
					ticket,
					hint,
				);
			},
			report: (id, result) => {
				if (this.#closed) {
					return;
				}
				this.#deliver(
					peerKey,
					'ok' in result
						? internal.pipeConnected(id, result.ok)
						: internal.pipeFailed(id, result.error),
				);
			},
			join: (ticket, hint, signal) => this.#join(ticket, hint, signal),
			leave: (ticket) => {
				if (this.#closed) {
					return;
				}
				const { rendezvous, token, offerer } = decodeTicket(ticket);
				this.#rendezvousSend(keyOf(rendezvous), {
					kind: 'leave',
					token,
					offerer,
				});
			},
			sent: (ticket, destination) => {
				const { rendezvous, token, offerer } = decodeTicket(ticket);
				if (keyOf(rendezvous) === this.#meKey) {
					this.#broker.sent(token, offerer, keyOf(destination));
				}
			},
		};
	}

	#registerResources(holder: Key, parked: Parked): void {
		for (const [id, cleanup] of parked) {
			this.#resources.set(id, { holder, cleanup });
		}
	}

	#forwarderFor(to: Key): Connection | undefined {
		const hop = this.#set.nextHop(to);
		return hop === undefined ? undefined : this.#connections.get(hop);
	}

	#outboxFor(peer: Key): Outbox | null {
		return this.#forwarderFor(peer)?.outbox ?? null;
	}

	#deliver(
		to: Key,
		message: Uint8Array,
		extra: Omit<Held, 'message'> = {},
	): void {
		if (this.#closed) {
			return;
		}
		const lane = extra.lane ?? CONTROL;
		const outbox = this.#outboxFor(to);
		if (outbox === null || !this.#sendParked(to, outbox)) {
			this.#park(to, { message, ...extra, lane });
			return;
		}
		if (!outbox.route(message, local(to), lane)) {
			this.#park(to, { message, ...extra, lane });
		}
	}

	#unpark(to: Key, rid: number): Held | undefined {
		const held = this.#parked.get(to);
		const at = held?.findIndex((h) => h.rid === rid) ?? -1;
		if (at < 0) {
			return undefined;
		}
		const [found] = held!.splice(at, 1);
		if (held!.length === 0) {
			this.#parked.delete(to);
		}
		return found;
	}

	#release(resources: Parked | undefined): void {
		for (const [id, cleanup] of resources ?? []) {
			if (this.#resources.delete(id)) {
				cleanup();
			}
		}
	}

	#flushParked(to: Key): void {
		if (!this.#parked.has(to)) {
			return;
		}
		const outbox = this.#outboxFor(to);
		if (outbox !== null) {
			this.#sendParked(to, outbox);
		}
	}

	#sendParked(to: Key, outbox: Outbox): boolean {
		const held = this.#parked.get(to);
		if (held === undefined) {
			return true;
		}
		this.#parked.delete(to);
		log.debug(`route appeared, sending ${held.length} held messages`);
		while (held.length > 0) {
			if (!outbox.route(held[0].message, local(to), held[0].lane ?? CONTROL)) {
				this.#parked.set(to, held);
				return false;
			}
			held.shift();
		}
		return true;
	}

	#park(to: Key, message: Held): void {
		let held = this.#parked.get(to);
		if (held === undefined) {
			held = [];
			this.#parked.set(to, held);
			log.debug('no route, holding messages until one appears');
		}
		if (held.length >= PARKED_LIMIT) {
			log.warn(
				`no route and ${PARKED_LIMIT} messages already waiting for one, dropping`,
			);
			return;
		}
		held.push(message);
	}

	#apply(events: RouteEvent<Key>[]): void {
		const reachable: Key[] = [];
		const changes: Array<[Key, boolean]> = [];
		for (const event of events) {
			switch (event.kind) {
				case 'reachable':
					this.#inbandCarrier(event.to, true);
					reachable.push(event.to);
					changes.push([event.to, true]);
					break;
				case 'unreachable':
					this.#onUnreachable(event.to);
					changes.push([event.to, false]);
					break;
				case 'advertise':
					this.#advertise(event.neighbor, event.to, event.rtt, event.path);
					break;
				case 'update': {
					const index = this.#connections.get(event.neighbor)?.outbox
						.assigned(event.to);
					if (index !== undefined) {
						this.#sendRoute(
							event.neighbor,
							internal.updateForwarded(
								index,
								event.rtt,
								event.path.map(bytesOf),
							),
						);
					}
					break;
				}
				case 'withdraw':
					this.#withdraw(event.neighbor, event.to);
					break;
			}
		}
		for (const to of reachable) {
			if (!this.#set.has(to)) {
				continue;
			}
			this.#flushParked(to);
			this.#onPeerReachable(to);
			const waiters = this.#waiters.get(to);
			this.#waiters.delete(to);
			for (const waiter of waiters ?? []) {
				waiter.resolve();
			}
		}
		this.#notifyReachability(changes);
	}

	#onPeerReachable(to: Key): void {
		const set = this.#remoteCaps.get(to);
		if (set === undefined || set.size === 0 || this.#capSyncInFlight.has(to)) {
			return;
		}
		const detached: RemoteCapRef[] = [];
		const entries: CapSyncEntry.Ty[] = [];
		for (const ref of set) {
			if (
				ref.resumable && ref.status.kind === 'detached' &&
				ref.resumeId !== null
			) {
				detached.push(ref);
				entries.push({
					interface_id: ref.interfaceId,
					resume_id: ref.resumeId,
				});
			}
		}
		if (entries.length === 0) {
			return;
		}
		this.#capSyncInFlight.add(to);
		this.#sendCapSync(to, entries)
			.then((statuses) => {
				for (let i = 0; i < detached.length; i++) {
					const ref = detached[i];
					const status = statuses[i];
					if (status === undefined) {
						ref.markRevoked({
							kind: 'failure',
							value: { kind: 'expired' },
						});
					} else if (status.kind === 'alive') {
						ref.markActive(status.value);
					} else {
						ref.markRevoked(status.value);
					}
				}
			})
			.catch((e) => {
				log.debug('cap_sync failed on reconnect', e);
			})
			.finally(() => {
				this.#capSyncInFlight.delete(to);
			});
	}

	#nextRequestId(): number {
		while (true) {
			this.#lastRequestId = this.#lastRequestId % MAX_REQUEST_ID + 1;
			const id = this.#lastRequestId;
			if (this.#responses.has(id)) {
				continue;
			}
			let acking = false;
			for (const connection of this.#connections.values()) {
				acking ||= connection.acks.has(id);
			}
			if (!acking) {
				return id;
			}
		}
	}

	#advertise(neighbor: Key, to: Key, rtt: number, path: Key[]): void {
		const index = this.#connections.get(neighbor)?.outbox.assign(to);
		if (index === undefined) {
			if (this.#connections.has(neighbor)) {
				log.warn('no free address index, route waits for one');
			}
			return;
		}
		this.#sendRoute(
			neighbor,
			internal.addForwarded(index, bytesOf(to), rtt, path.map(bytesOf)),
		);
	}

	#withdraw(neighbor: Key, to: Key): void {
		const connection = this.#connections.get(neighbor);
		const withdrawn = connection?.outbox.withdraw(to);
		if (connection === undefined || withdrawn === undefined) {
			return;
		}
		const rid = this.#nextRequestId();
		connection.acks.set(rid, withdrawn);
		this.#sendRoute(neighbor, internal.removeForwarded(withdrawn.index, rid));
	}

	#acked(connection: Connection, rid: number): boolean {
		const withdrawn = connection.acks.get(rid);
		if (withdrawn === undefined) {
			return false;
		}
		connection.acks.delete(rid);
		withdrawn.flushed.then((flushed) => {
			if (flushed) {
				this.#indexDrained(connection, withdrawn.index);
			}
		});
		return true;
	}

	#indexDrained(connection: Connection, index: number): void {
		if (this.#connections.get(connection.key) !== connection) {
			return;
		}
		let freed = index;
		while (true) {
			const reused = connection.outbox.release(freed);
			if (reused === undefined) {
				return;
			}
			const [to, assigned] = reused;
			const told = this.#set.told(connection.key, to);
			if (told !== undefined) {
				this.#sendRoute(
					connection.key,
					internal.addForwarded(
						assigned,
						bytesOf(to),
						told.rtt,
						told.path.map(bytesOf),
					),
				);
				return;
			}
			const unused = connection.outbox.withdraw(to);
			if (unused === undefined) {
				return;
			}
			freed = unused.index;
		}
	}

	#removedForwarded(connection: Connection, index: number, rid: number): void {
		const { to, flushed } = connection.outbox.forget(index);
		if (to === undefined) {
			log.warn(`peer withdrew unknown address index ${index}`);
		} else if (this.#set.learnedFrom(connection.key, to)) {
			this.#apply(this.#set.withdrawn(connection.key, to));
		} else {
			log.debug('peer withdrew a refused route');
		}
		flushed.then((flushed) => {
			if (flushed) {
				connection.outbox.push(
					internal.responseOk(rid, EMPTY),
					CONTROL,
				);
			}
		});
	}

	#handleRoute(
		connection: Connection,
		incoming: internal.Incoming,
		rid: number | null,
	): void {
		const source = connection.key;
		if (incoming.kind === 'add_forwarded' && rid === null) {
			const to = keyOf(incoming.to);
			if (!connection.outbox.learn(incoming.index, to)) {
				log.warn(`peer advertised unusable address index ${incoming.index}`);
				return;
			}
			const path = incoming.path.map(keyOf);
			if (!this.#importRoute(source, to, path)) {
				log.debug('refused an advertised route');
				return;
			}
			this.#apply(this.#set.advertised(source, to, incoming.rtt, path));
			return;
		}
		if (incoming.kind === 'update_forwarded' && rid === null) {
			const to = connection.outbox.learned(incoming.index);
			if (to === undefined) {
				log.warn(`peer updated unknown address index ${incoming.index}`);
				return;
			}
			const path = incoming.path.map(keyOf);
			const known = this.#set.learnedFrom(source, to);
			if (this.#importRoute(source, to, path)) {
				this.#apply(
					known
						? this.#set.updated(source, to, incoming.rtt, path)
						: this.#set.advertised(source, to, incoming.rtt, path),
				);
			} else if (known) {
				log.debug('refused an updated route');
				this.#apply(this.#set.withdrawn(source, to));
			} else {
				log.debug('refused a route update');
			}
			return;
		}
		if (incoming.kind === 'remove_forwarded' && rid !== null) {
			this.#removedForwarded(connection, incoming.index, rid);
			return;
		}
		log.warn('peer sent a malformed route message');
	}

	#sendRoute(neighbor: Key, message: Uint8Array): void {
		const connection = this.#connections.get(neighbor);
		if (connection !== undefined && !connection.outbox.push(message, CONTROL)) {
			log.debug('route update lost: port closed');
		}
	}

	#onUnreachable(to: Key): void {
		this.#rendezvousAll(this.#broker.unreachable(to));
		for (const [key, wait] of [...this.#joins]) {
			if (wait.rendezvous === to) {
				this.#joins.delete(key);
				wait.reject(new Error("the pipe's rendezvous became unreachable"));
			}
		}
		for (const [key, brokered] of [...this.#brokeredSessions]) {
			if (brokered.rendezvous === to) {
				this.#brokeredSessions.delete(key);
			}
		}
		this.#inbandCarrier(to, false);
		const discErr = new RpcError('disconnected', 'peer disconnected');
		const discWireErr = rpcErrorToWireError(discErr);
		for (const [id, pending] of [...this.#responses]) {
			if (pending.target === to) {
				this.#responses.delete(id);
				this.#failPending(pending, discErr, discWireErr);
			}
		}
		for (const [runKey, entry] of [...this.#running]) {
			if (entry.senderKey === to) {
				this.#running.delete(runKey);
				entry.controller.abort(discErr);
			}
		}
		// Detach client-side remote capability refs targeting `to`.
		this.#capSyncInFlight.delete(to);
		const remoteSet = this.#remoteCaps.get(to);
		if (remoteSet !== undefined) {
			for (const ref of [...remoteSet]) {
				ref.markDetached();
			}
		}
		for (const [id, pipe] of [...this.#offeredPipes]) {
			if (pipe.peer === to) {
				this.#offeredPipes.delete(id);
				pipe.outcome.push({ kind: 'unreachable' });
				pipe.outcome.close();
			}
		}
		const cleanups: Cleanup[] = [];
		for (const [id, resource] of [...this.#resources]) {
			if (resource.holder === to) {
				this.#resources.delete(id);
				cleanups.push(resource.cleanup);
			}
		}
		for (const cleanup of cleanups) {
			cleanup();
		}
		// Partition exported capabilities for `to`:
		// - Resumable caps move into the grace table (preserving scoped Pipes; dropping ephemeral child streams).
		// - Non-resumable caps tear down immediately.
		const capsForPeer = [...this.#exportedCaps.values()].filter(
			(e) => e.holder === to,
		);
		for (const entry of capsForPeer) {
			if (
				!entry.resumable || entry.resumeId === null || entry.resumeKey === null
			) {
				this.#teardownExportedCap(to, entry.id, null);
			}
		}
		for (const entry of capsForPeer) {
			if (
				!entry.resumable || entry.resumeId === null || entry.resumeKey === null
			) {
				continue;
			}
			const key = `${to}:${entry.id}`;
			if (this.#exportedCaps.get(key) !== entry) {
				continue;
			}
			this.#exportedCaps.delete(key);
			for (const childId of [...entry.scopedChildCaps]) {
				this.#teardownExportedCap(to, childId, null);
			}
			entry.scopedChildCaps.clear();
			entry.scopedRequests.clear();
			const resumeKey = entry.resumeKey;
			if (this.#capGraceMs > 0) {
				const existing = this.#graceCaps.get(resumeKey);
				if (existing !== undefined) {
					clearTimeout(existing.timer);
					this.#graceCaps.delete(resumeKey);
					existing.unhookControl?.();
					for (const pipeId of existing.scopedPipes) {
						this.#resetPipeForCap(to, pipeId, 'capability grace replaced');
					}
					existing.server.onRelease?.();
				}
				const grace: GraceCap = {
					holder: to,
					interfaceId: entry.interfaceId,
					resumeId: entry.resumeId,
					resumeKey,
					server: entry.server,
					raw: entry.raw,
					control: entry.control,
					unhookControl: entry.unhookControl,
					scopedPipes: entry.scopedPipes,
					timer: setTimeout(() => {
						if (this.#graceCaps.get(resumeKey) !== grace) {
							return;
						}
						this.#graceCaps.delete(resumeKey);
						grace.unhookControl?.();
						for (const pipeId of grace.scopedPipes) {
							this.#resetPipeForCap(to, pipeId, 'capability grace expired');
						}
						grace.scopedPipes.clear();
						grace.server.onRelease?.();
					}, this.#capGraceMs),
				};
				this.#graceCaps.set(resumeKey, grace);
			} else {
				entry.unhookControl?.();
				for (const pipeId of entry.scopedPipes) {
					this.#resetPipeForCap(to, pipeId, 'peer disconnected');
				}
				entry.scopedPipes.clear();
				entry.server.onRelease?.();
			}
		}
		for (const [key, slot] of [...this.#promises]) {
			if (slot.callerKey === to) {
				this.#promises.delete(key);
				this.#cleanupPromiseSlot(slot, discWireErr);
			}
		}
	}

	#inbandCarrier(peer: Key, up: boolean): void {
		const now = performance.now();
		for (const entry of this.#sessions.values()) {
			if (entry.peer !== peer) {
				continue;
			}
			entry.shared.update((s) => {
				if (up) {
					s.session.carrierUp(INBAND, INBAND_RANK, true);
				} else {
					s.session.carrierDown(INBAND, now);
				}
			});
		}
	}

	#carriersToOpen(peer: Key, hint: string): CarrierOpen[] {
		return this.#carriers
			.filter((c) =>
				this.#carrierAvailable.get(`${c.name}\u0000${peer}`) === true
			)
			.map((c) => ({
				name: c.name,
				rank: c.rank,
				open: () => c.carrier.open(this.#decodeAddress(bytesOf(peer)), hint),
			}));
	}

	#carrierUsable(name: string, peer: Key): boolean {
		return this.#carrierAvailable.get(`${name}\u0000${peer}`) ?? true;
	}

	#startSession(
		peer: Key,
		id: ResourceId,
		role: Role,
		hint: string,
		first: Frame | null,
	): Shared {
		const now = performance.now();
		const shared = new Shared(this.#sessionConfig, now);
		const routable = this.#outboxFor(peer) !== null;
		shared.update((s) => {
			if (routable) {
				s.session.carrierUp(INBAND, INBAND_RANK, true);
			}
			if (first !== null) {
				s.session.handle(first, now);
			} else {
				s.session.hello();
			}
		});
		const key = sessionKey(peer, id, role);
		const stop = spawn(shared, {
			host: this.#host,
			peer,
			id,
			role,
			key,
			hint,
		});
		this.#sessions.set(key, { peer, shared, stop });
		return shared;
	}

	#receivedPipeFrame(
		source: Key,
		id: ResourceId,
		fromOfferer: boolean,
		frame: Frame,
	): void {
		const role: Role = fromOfferer ? 'connector' : 'offerer';
		const key = sessionKey(source, id, role);
		const entry = this.#sessions.get(key);
		if (entry !== undefined) {
			const now = performance.now();
			entry.shared.update((s) => s.session.handle(frame, now));
			return;
		}
		if (role === 'offerer') {
			const pending = this.#pendingSessions.get(id);
			if (pending !== undefined) {
				if (pending.peer === source) {
					this.#pendingSessions.delete(id);
					const shared = this.#startSession(
						source,
						id,
						role,
						pending.hint,
						frame,
					);
					pending.accept(shared.stream());
					return;
				}
				log.warn(`pipe ${id} frame from a peer it wasn't offered to`);
				return;
			}
		}
		if (frame.kind === 'reset') {
			return;
		}
		this.#deliver(
			source,
			internal.pipeFrame(id, !fromOfferer, {
				kind: 'reset',
				value: 'no such pipe',
			}),
		);
	}

	#receivedPipeOutcome(source: Key, id: ResourceId, outcome: Outcome): void {
		const pipe = this.#offeredPipes.get(id);
		if (pipe === undefined) {
			log.debug(`pipe ${id} outcome arrived after it was settled`);
			return;
		}
		if (pipe.peer !== source) {
			log.warn(`pipe ${id} outcome from a peer it wasn't offered to`);
			return;
		}
		this.#offeredPipes.delete(id);
		pipe.outcome.push(outcome);
		pipe.outcome.close();
	}

	#handleInternal(source: Key, incoming: internal.Incoming): void {
		switch (incoming.kind) {
			case 'add_forwarded':
			case 'update_forwarded':
			case 'remove_forwarded':
			case 'cap_sync':
				return;
			case 'cancel_request': {
				const runKey = `${incoming.rid}:${source}`;
				const entry = this.#running.get(runKey);
				if (entry !== undefined) {
					this.#running.delete(runKey);
					if (entry.ownerCap !== null) {
						this.#exportedCaps.get(`${source}:${entry.ownerCap}`)
							?.scopedRequests.delete(runKey);
					}
					entry.controller.abort(
						new RpcError('cancelled', 'request cancelled'),
					);
				}
				return;
			}
			case 'cap_release': {
				const key = `${source}:${incoming.id}`;
				const entry = this.#exportedCaps.get(key);
				if (entry === undefined) {
					return;
				}
				entry.refCount -= incoming.count;
				if (entry.refCount <= 0) {
					this.#teardownExportedCap(source, incoming.id, null);
				}
				return;
			}
			case 'cap_revoke': {
				this.#handleCapRevoke(source, incoming.id, incoming.reason);
				return;
			}
			case 'finish_promise': {
				const key = `${source}:${incoming.rid}`;
				const slot = this.#promises.get(key);
				if (slot !== undefined) {
					this.#promises.delete(key);
					this.#cleanupPromiseSlot(
						slot,
						brokenWireError('promise finished before resolution'),
					);
				}
				return;
			}
			case 'resource_dropped': {
				const resource = this.#resources.get(incoming.id);
				if (resource === undefined) {
					return;
				}
				if (resource.holder !== source) {
					log.warn('resource dropped by a non-holder');
					return;
				}
				this.#resources.delete(incoming.id);
				resource.cleanup();
				return;
			}
			case 'pipe_connected':
				this.#receivedPipeOutcome(source, incoming.id, {
					kind: 'connected',
					provider: incoming.provider,
				});
				return;
			case 'pipe_failed':
				this.#receivedPipeOutcome(source, incoming.id, {
					kind: 'failed',
					error: incoming.error,
				});
				return;
			case 'pipe_frame':
				this.#receivedPipeFrame(
					source,
					incoming.id,
					incoming.fromOfferer,
					incoming.frame,
				);
				return;
			case 'datagram':
				return;
			case 'rendezvous':
				this.#rendezvous(source, incoming.message);
				return;
		}
	}

	#handleCapRevoke(source: Key, id: CapId, reason: WireErrorTy): void {
		const set = this.#remoteCaps.get(source);
		if (set === undefined) {
			return;
		}
		for (const ref of [...set]) {
			if (ref.id === id) {
				ref.markRevoked(reason);
			}
		}
	}

	#handleCapSync(
		sender: A,
		senderKey: Key,
		rid: number,
		caps: CapSyncEntry.Ty[],
	): void {
		// Zombie cleanup: any grace cap for sender omitted from caps is released immediately.
		const requestedKeys = new Set(
			caps.map((e) => resumeKeyOf(senderKey, e.interface_id, e.resume_id)),
		);
		for (const [rKey, grace] of [...this.#graceCaps]) {
			if (grace.holder === senderKey && !requestedKeys.has(rKey)) {
				clearTimeout(grace.timer);
				this.#graceCaps.delete(rKey);
				grace.unhookControl?.();
				for (const pipeId of grace.scopedPipes) {
					this.#resetPipeForCap(
						senderKey,
						pipeId,
						'capability omitted from cap_sync',
					);
				}
				grace.scopedPipes.clear();
				grace.server.onRelease?.();
			}
		}

		type Step =
			| { kind: 'done'; status: CapSyncStatus.Ty }
			| {
				kind: 'invoke';
				interfaceId: number;
				resumeId: Uint8Array;
				resumeKey: string;
				reg: {
					errorEncoders: ReadonlyMap<number, ErrorEncoder>;
					handler: ResumeCapHandler<A>;
				};
			};

		const plan: Step[] = [];
		for (const entry of caps) {
			const rKey = resumeKeyOf(senderKey, entry.interface_id, entry.resume_id);
			const tombstone = this.#revokedResumeIds.get(rKey);
			if (tombstone !== undefined) {
				plan.push({
					kind: 'done',
					status: { kind: 'dead', value: tombstone },
				});
				continue;
			}
			let existingActive: ExportedCap | undefined;
			for (const active of this.#exportedCaps.values()) {
				if (active.holder === senderKey && active.resumeKey === rKey) {
					existingActive = active;
					break;
				}
			}
			if (existingActive !== undefined) {
				existingActive.refCount++;
				plan.push({
					kind: 'done',
					status: { kind: 'alive', value: existingActive.id },
				});
				continue;
			}
			const grace = this.#graceCaps.get(rKey);
			if (grace !== undefined) {
				clearTimeout(grace.timer);
				this.#graceCaps.delete(rKey);
				grace.unhookControl?.();
				const alreadyRevoked = grace.control?.revokedError() ?? null;
				if (alreadyRevoked !== null) {
					recordTombstone(this.#revokedResumeIds, rKey, alreadyRevoked);
					for (const pipeId of grace.scopedPipes) {
						this.#resetPipeForCap(senderKey, pipeId, 'capability revoked');
					}
					grace.scopedPipes.clear();
					grace.server.onRelease?.();
					plan.push({
						kind: 'done',
						status: { kind: 'dead', value: alreadyRevoked },
					});
					continue;
				}
				const newId = this.#allocCapId(senderKey);
				const newKey = `${senderKey}:${newId}`;
				const reExported: ExportedCap = {
					holder: senderKey,
					id: newId,
					refCount: 1,
					server: grace.server,
					raw: grace.raw,
					control: grace.control,
					unhookControl: null,
					ownerCap: null,
					resumable: true,
					interfaceId: grace.interfaceId,
					resumeId: grace.resumeId,
					resumeKey: rKey,
					scopedRequests: new Set(),
					scopedChildCaps: new Set(),
					scopedPipes: grace.scopedPipes,
				};
				this.#exportedCaps.set(newKey, reExported);
				if (grace.control !== null) {
					reExported.unhookControl = grace.control.addHook((reason) => {
						this.#revokeExportedCap(senderKey, newId, rKey, reason);
					});
				}
				plan.push({
					kind: 'done',
					status: { kind: 'alive', value: newId },
				});
				continue;
			}
			const reg = this.#resumeHandlers.get(entry.interface_id);
			if (reg !== undefined) {
				plan.push({
					kind: 'invoke',
					interfaceId: entry.interface_id,
					resumeId: entry.resume_id,
					resumeKey: rKey,
					reg,
				});
				continue;
			}
			plan.push({
				kind: 'done',
				status: {
					kind: 'dead',
					value: { kind: 'failure', value: { kind: 'expired' } },
				},
			});
		}

		const hasInvoke = plan.some((s) => s.kind === 'invoke');
		if (!hasInvoke) {
			const statuses = plan.map((s) =>
				(s as { kind: 'done'; status: CapSyncStatus.Ty }).status
			);
			this.#deliver(
				senderKey,
				internal.responseOk(rid, internal.encodeCapSyncResponse(statuses)),
			);
			return;
		}

		(async () => {
			const statuses: CapSyncStatus.Ty[] = [];
			for (const step of plan) {
				if (step.kind === 'done') {
					statuses.push(step.status);
					continue;
				}
				try {
					const handle = await step.reg.handler(sender, step.resumeId);
					if (this.#closed) {
						handle.dispose();
						return;
					}
					const st = handle.__inspect();
					if (st.kind === 'local') {
						const exported = this.#exportCap(
							senderKey,
							st.server,
							st.raw,
							st.control,
							null,
							step.resumeId,
						);
						statuses.push({ kind: 'alive', value: exported.id });
					} else if (st.kind === 'broken') {
						statuses.push({ kind: 'dead', value: st.error });
					} else {
						const proxy = new ProxyCapServer(handle, {
							interfaceId: step.interfaceId,
							isResumable: true,
							resumeId: step.resumeId,
						});
						const exported = this.#exportCap(
							senderKey,
							proxy,
							proxy,
							proxy.control,
							null,
							step.resumeId,
						);
						statuses.push({ kind: 'alive', value: exported.id });
					}
				} catch (e) {
					statuses.push({
						kind: 'dead',
						value: errorToWireError(e, step.reg.errorEncoders),
					});
				}
			}
			if (!this.#closed) {
				this.#deliver(
					senderKey,
					internal.responseOk(rid, internal.encodeCapSyncResponse(statuses)),
				);
			}
		})();
	}

	#enqueue(source: Connection, message: Uint8Array): Promise<void> {
		return new Promise((done) => {
			this.#incoming.push([source, message, done]);
			if (!this.#processing) {
				this.#process();
			}
		});
	}

	async #process(): Promise<void> {
		this.#processing = true;
		try {
			while (this.#incoming.length > 0 && !this.#closed) {
				const [source, message, done] = this.#incoming.shift()!;
				try {
					const blocking = this.#handle(source, message);
					if (blocking !== undefined) {
						await blocking;
					}
				} catch (e) {
					log.warn('failed to handle an incoming packet', e);
				} finally {
					done();
				}
			}
		} finally {
			this.#processing = false;
		}
	}

	#respondFailure(
		rid: number,
		to: Key,
		bulk: boolean,
		failure: RpcFailure.Ty,
	): void {
		const lane = internal.responseLane(this.#meKey, to, rid, bulk);
		this.#deliver(to, internal.responseFailed(rid, failure, bulk), { lane });
	}

	#respondWireError(
		rid: number,
		to: Key,
		bulk: boolean,
		error: WireErrorTy,
		ownerCap: CapId | null = null,
	): void {
		const lane = internal.responseLane(this.#meKey, to, rid, bulk, ownerCap);
		this.#deliver(to, internal.responseWireError(rid, error, bulk), { lane });
	}

	#handle(
		connection: Connection,
		message: Uint8Array,
	): Promise<void> | undefined {
		const packetSource = connection.key;
		if (this.#connections.get(packetSource) !== connection) {
			log.debug('message from a replaced connection');
			return;
		}
		let header: Header.Ty;
		try {
			header = internal.decodeBody(message, Header.deserialize);
		} catch (e) {
			log.warn('malformed incoming packet', e);
			return;
		}
		const [senderIndex, receiverIndex] = packet.indexes(header);
		const senderKey = senderIndex === PEER
			? packetSource
			: connection.outbox.learned(senderIndex);
		const receiverKey = receiverIndex === PEER
			? this.#meKey
			: connection.outbox.addressed(receiverIndex);
		if (senderKey === undefined || receiverKey === undefined) {
			log.debug(
				`unknown address index ${senderIndex} -> ${receiverIndex} in a message`,
			);
			return;
		}
		const transit: Addressing = {
			kind: 'transit',
			sender: senderKey,
			receiver: receiverKey,
		};
		if (header.body.kind === 'response') {
			const response = header.body.value;
			const from = senderKey;
			const origin = receiverKey;
			if (!this.#set.mayBeForwarderFor(packetSource, from)) {
				log.warn('response came through a peer which can not forward it');
				return;
			}
			if (origin === this.#meKey) {
				const rid = response.rid;
				if (senderIndex === PEER && this.#acked(connection, rid)) {
					return;
				}
				this.#handleResponse(from, rid, response.status);
				return;
			}
			if (!this.#forward(packetSource, from, origin, { kind: 'response' })) {
				log.warn('refused to forward a response');
				return;
			}
			const forwarder = this.#forwarderFor(origin);
			if (forwarder === undefined) {
				log.warn('could not forward a response');
				return;
			}
			const lane = internal.responseLane(
				from,
				origin,
				response.rid,
				response.bulk,
			);
			if (!forwarder.outbox.route(message, transit, lane)) {
				log.warn('failed to forward');
			}
			return;
		}
		const request = header.body.value;
		const rid = request.rid.kind === 'some' ? request.rid.value : null;
		const bulk = request.bulk;
		const trackPromise = request.track_promise;
		if (!this.#set.mayBeForwarderFor(packetSource, senderKey)) {
			log.warn('request came through a peer which can not forward it');
			return;
		}
		if (receiverKey !== this.#meKey) {
			const transitService = request.target.kind === 'service'
				? request.target.value
				: 0;
			if (
				!this.#forward(packetSource, senderKey, receiverKey, {
					kind: 'request',
					service: transitService,
					method: request.method,
				})
			) {
				log.warn('refused to forward a message');
				if (rid !== null) {
					this.#respondFailure(
						rid,
						senderKey,
						bulk,
						{ kind: 'internal', value: 'could not forward message: refused' },
					);
				}
				return;
			}
			const forwarder = this.#forwarderFor(receiverKey);
			if (forwarder === undefined) {
				if (rid !== null) {
					this.#respondFailure(
						rid,
						senderKey,
						bulk,
						{
							kind: 'internal',
							value: 'could not forward message: no connection',
						},
					);
				}
				log.warn('could not forward a message');
				return;
			}
			if (internal.isDatagram(request.target, request.method)) {
				forwarder.outbox.tryRouteBulk(
					internal.datagramFlow(senderKey, receiverKey),
					message,
					transit,
				);
				return;
			}
			const lane = bulk
				? internal.requestLane(senderKey, receiverKey, request.target, true)
				: internal.forwardLane(
					request.target,
					request.method,
					senderKey,
					receiverKey,
					request.body,
				);
			if (!forwarder.outbox.route(message, transit, lane)) {
				log.warn('failed to forward');
				if (rid !== null) {
					this.#respondFailure(
						rid,
						senderKey,
						bulk,
						{
							kind: 'internal',
							value: 'could not forward message: no connection',
						},
					);
				}
			}
			return;
		}
		const senderBytes = bytesOf(senderKey);
		const { target, method } = request;
		if (target.kind === 'cap') {
			const capKey = `${senderKey}:${target.value}`;
			const entry = this.#exportedCaps.get(capKey);
			if (entry === undefined) {
				const tombstone = this.#revokedCapIds.get(capKey);
				const wireErr: WireErrorTy = tombstone ?? {
					kind: 'failure',
					value: { kind: 'unknown_capability' },
				};
				if (trackPromise && rid !== null) {
					this.#promises.set(`${senderKey}:${rid}`, {
						kind: 'failed',
						callerKey: senderKey,
						error: wireErr,
					});
				}
				if (rid !== null) {
					this.#respondWireError(rid, senderKey, bulk, wireErr);
				}
				return;
			}
			return this.#dispatchCapServer(
				entry.server,
				senderKey,
				senderBytes,
				method,
				rid,
				bulk,
				trackPromise,
				request.body,
				entry.id,
			);
		}
		if (target.kind === 'promise') {
			const promiseRid = target.value.rid;
			const promisePath = target.value.path;
			const slot = this.#promises.get(`${senderKey}:${promiseRid}`);
			if (slot === undefined) {
				const wireErr = brokenWireError('unknown or finished promise');
				if (trackPromise && rid !== null) {
					this.#promises.set(`${senderKey}:${rid}`, {
						kind: 'failed',
						callerKey: senderKey,
						error: wireErr,
					});
				}
				if (rid !== null) {
					this.#respondWireError(rid, senderKey, bulk, wireErr);
				}
				return;
			}
			if (slot.kind === 'pending') {
				if (slot.queued.length >= PROMISE_QUEUE_LIMIT) {
					const wireErr: WireErrorTy = {
						kind: 'failure',
						value: {
							kind: 'protocol',
							value: 'promise pipeline queue limit exceeded',
						},
					};
					if (trackPromise && rid !== null) {
						this.#promises.set(`${senderKey}:${rid}`, {
							kind: 'failed',
							callerKey: senderKey,
							error: wireErr,
						});
					}
					if (rid !== null) {
						this.#respondWireError(rid, senderKey, bulk, wireErr);
					}
					return;
				}
				if (trackPromise && rid !== null) {
					this.#promises.set(`${senderKey}:${rid}`, {
						kind: 'pending',
						callerKey: senderKey,
						callerBytes: senderBytes,
						queued: [],
						argWaiters: [],
					});
				}
				slot.queued.push({
					path: Array.from(promisePath),
					method,
					rid,
					bulk,
					trackPromise,
					body: request.body,
				});
				return;
			}
			if (slot.kind === 'failed') {
				if (trackPromise && rid !== null) {
					this.#promises.set(`${senderKey}:${rid}`, {
						kind: 'failed',
						callerKey: senderKey,
						error: slot.error,
					});
				}
				if (rid !== null) {
					this.#respondWireError(rid, senderKey, bulk, slot.error);
				}
				return;
			}
			const handle = slot.caps.get(pathKey(promisePath));
			if (handle === undefined) {
				const wireErr = brokenWireError('missing capability at promise path');
				if (trackPromise && rid !== null) {
					this.#promises.set(`${senderKey}:${rid}`, {
						kind: 'failed',
						callerKey: senderKey,
						error: wireErr,
					});
				}
				if (rid !== null) {
					this.#respondWireError(rid, senderKey, bulk, wireErr);
				}
				return;
			}
			return this.#dispatchCapHandle(
				handle,
				senderKey,
				senderBytes,
				method,
				rid,
				bulk,
				trackPromise,
				request.body,
			);
		}
		let sender: A;
		try {
			sender = this.#decodeAddress(senderBytes);
		} catch (e) {
			log.warn('malformed sender address', e);
			return;
		}
		const service = target.value;
		if (service === internal.ID) {
			let incoming: internal.Incoming;
			try {
				incoming = internal.decode(method, request.body);
			} catch (e) {
				log.warn('malformed internal message', sender, e);
				return;
			}
			if (internal.isRoute(method)) {
				if (senderIndex !== PEER) {
					log.warn('route message relayed by another peer', sender);
					return;
				}
				this.#handleRoute(connection, incoming, rid);
				return;
			}
			if (incoming.kind === 'cap_sync' && rid !== null) {
				this.#handleCapSync(sender, senderKey, rid, incoming.caps);
				return;
			}
			if (rid !== null) {
				log.warn('peer sent a request to the internal service', sender);
				return;
			}
			if (incoming.kind === 'datagram') {
				const handler = this.#datagrams.get(incoming.channel);
				if (handler === undefined) {
					log.debug(`datagram on unknown channel ${incoming.channel}`);
					return;
				}
				try {
					handler(sender, incoming.payload);
				} catch (e) {
					log.warn('datagram handler failed', e);
				}
				return;
			}
			this.#handleInternal(senderKey, incoming);
			return;
		}
		const endpoint = this.#endpoints.get(`${service}:${method}`);
		const call = new Call(
			this,
			sender,
			senderKey,
			senderBytes,
			request.body,
			bulk,
		);
		if (endpoint?.kind === 'request' && rid !== null) {
			if (trackPromise) {
				this.#promises.set(`${senderKey}:${rid}`, {
					kind: 'pending',
					callerKey: senderKey,
					callerBytes: senderBytes,
					queued: [],
					argWaiters: [],
				});
			}
			this.#runRequest(
				endpoint,
				sender,
				senderKey,
				rid,
				bulk,
				trackPromise,
				call,
			);
			return;
		}
		if (endpoint?.kind === 'notification' && rid === null) {
			const running = (async () => {
				try {
					await endpoint.handler(sender, call);
				} catch (e) {
					log.warn(
						`notification handler for ${hex(service)}/${method} failed`,
						e,
					);
				}
			})();
			return endpoint.blocking ? running : undefined;
		}
		if (endpoint === undefined && rid !== null) {
			log.warn(`no handler found for ${hex(service)}/${method} request`);
			const failure: RpcFailure.Ty = this.#services.has(service)
				? { kind: 'unknown_method' }
				: { kind: 'unknown_service' };
			if (trackPromise) {
				this.#promises.set(`${senderKey}:${rid}`, {
					kind: 'failed',
					callerKey: senderKey,
					error: { kind: 'failure', value: failure },
				});
			}
			this.#respondFailure(rid, senderKey, bulk, failure);
			return;
		}
		if (endpoint === undefined) {
			log.warn(`no handler found for ${hex(service)}/${method} notification`);
			return;
		}
		if (endpoint.kind === 'request') {
			log.warn(
				`${
					hex(service)
				}/${method} is a request, but was sent as a notification`,
			);
			return;
		}
		const protoErr: RpcFailure.Ty = {
			kind: 'protocol',
			value: 'method is a notification',
		};
		if (trackPromise && rid !== null) {
			this.#promises.set(`${senderKey}:${rid}`, {
				kind: 'failed',
				callerKey: senderKey,
				error: { kind: 'failure', value: protoErr },
			});
		}
		this.#respondFailure(rid!, senderKey, bulk, protoErr);
	}

	#createDynCall(
		senderKey: Key,
		senderBytes: Uint8Array,
		body: Uint8Array,
		ownerCap: CapId | null,
		bulk: boolean,
	): DynCall {
		return {
			body,
			bulk,
			decode: <T>(deserialize: (input: DecodeInput) => T): T => {
				try {
					return this.__decodeFrom(senderKey, senderBytes, body, deserialize);
				} catch (e) {
					log.warn('malformed capability message', e);
					throw new BadRequestError(errorMessage(e), e);
				}
			},
			encode: (serialize: (output: EncodeOutput) => void): Encoded => {
				return encodeWith(
					senderBytes,
					serialize,
					(hint) => this.pipePair(hint),
					this.__capEncodeHost(senderKey),
					this.__resourceIds,
					ownerCap,
				);
			},
			encodePromise: (
				serialize: (output: EncodeOutput) => void,
				collect: (resolve: (path: number[], handle: CapHandle) => void) => void,
			): Encoded => {
				const encoded = encodeWith(
					senderBytes,
					serialize,
					(hint) => this.pipePair(hint),
					this.__capEncodeHost(senderKey),
					this.__resourceIds,
					ownerCap,
				);
				const promiseCaps: Array<[number[], CapHandle]> = [];
				try {
					collect((path, handle) => {
						promiseCaps.push([path, handle.retain()]);
					});
					return { ...encoded, promiseCaps };
				} catch (e) {
					for (const [, h] of promiseCaps) {
						h.dispose();
					}
					throw e;
				}
			},
		};
	}

	#dispatchCapHandle(
		handle: CapHandle,
		senderKey: Key,
		senderBytes: Uint8Array,
		method: number,
		rid: number | null,
		bulk: boolean,
		trackPromise: boolean,
		body: Uint8Array,
	): Promise<void> | undefined {
		const state = handle.__inspect();
		if (state.kind === 'local') {
			const alreadyRevoked = state.control?.revokedError() ?? null;
			if (alreadyRevoked !== null) {
				if (trackPromise && rid !== null) {
					this.#failPromiseSlot(senderKey, rid, alreadyRevoked);
				}
				if (rid !== null) {
					this.#respondWireError(rid, senderKey, bulk, alreadyRevoked);
				}
				return;
			}
			return this.#dispatchCapServer(
				state.server,
				senderKey,
				senderBytes,
				method,
				rid,
				bulk,
				trackPromise,
				body,
				null,
			);
		}
		if (state.kind === 'broken') {
			if (trackPromise && rid !== null) {
				this.#failPromiseSlot(senderKey, rid, state.error);
			}
			if (rid !== null) {
				this.#respondWireError(rid, senderKey, bulk, state.error);
			}
			return;
		}
		// Remote / Promised / IncomingPromise cap stored in a promise slot:
		// proxy the raw request/notification directly onto it!
		if (rid === null) {
			handle.__proxyNotifyRaw(method, body, bulk);
			return;
		}
		const controller = new AbortController();
		const runKey = `${rid}:${senderKey}`;
		const entry: RunningEntry = {
			senderKey,
			rid,
			bulk,
			trackPromise,
			ownerCap: null,
			controller,
		};
		this.#running.set(runKey, entry);
		const retained = handle.retain();
		if (trackPromise && !this.#promises.has(`${senderKey}:${rid}`)) {
			this.#promises.set(`${senderKey}:${rid}`, {
				kind: 'pending',
				callerKey: senderKey,
				callerBytes: senderBytes,
				queued: [],
				argWaiters: [],
			});
		}
		(async () => {
			try {
				const respBody = await retained.__proxyRequestRaw(
					method,
					body,
					false,
					controller.signal,
					bulk,
				);
				if (this.#running.get(runKey) === entry) {
					this.#running.delete(runKey);
				}
				if (controller.signal.aborted || this.#closed) {
					if (trackPromise) {
						this.#failPromiseSlot(
							senderKey,
							rid,
							{ kind: 'failure', value: { kind: 'cancelled' } },
						);
					}
					return;
				}
				const lane = internal.responseLane(this.#meKey, senderKey, rid, bulk);
				this.#deliver(senderKey, internal.responseOk(rid, respBody, bulk), {
					lane,
				});
				if (trackPromise) {
					this.#failPromiseSlot(
						senderKey,
						rid,
						brokenWireError(
							'pipelining through proxied capability is not supported',
						),
					);
				}
			} catch (e) {
				if (this.#running.get(runKey) === entry) {
					this.#running.delete(runKey);
				}
				if (controller.signal.aborted || this.#closed) {
					if (trackPromise) {
						this.#failPromiseSlot(
							senderKey,
							rid,
							{ kind: 'failure', value: { kind: 'cancelled' } },
						);
					}
					return;
				}
				const encodedErr = encodeHandlerError(rid, e, new Map(), bulk);
				const lane = internal.responseLane(this.#meKey, senderKey, rid, bulk);
				this.#deliver(senderKey, encodedErr.packet, { lane });
				if (trackPromise) {
					this.#failPromiseSlot(senderKey, rid, encodedErr.wireError);
				}
			} finally {
				retained.dispose();
			}
		})();
		return;
	}

	#dispatchCapServer(
		server: DynCapServer,
		senderKey: Key,
		senderBytes: Uint8Array,
		method: number,
		rid: number | null,
		bulk: boolean,
		trackPromise: boolean,
		body: Uint8Array,
		ownerCap: CapId | null,
	): Promise<void> | undefined {
		const flags = server.methodFlags(method);
		const call = this.#createDynCall(
			senderKey,
			senderBytes,
			body,
			ownerCap,
			bulk,
		);
		if (flags === undefined) {
			const wireErr: WireErrorTy = {
				kind: 'failure',
				value: { kind: 'unknown_method' },
			};
			if (trackPromise && rid !== null) {
				this.#failPromiseSlot(senderKey, rid, wireErr);
			}
			if (rid !== null) {
				this.#respondWireError(rid, senderKey, bulk, wireErr, ownerCap);
			}
			return;
		}
		if (flags.kind === 'proxy') {
			if (rid === null) {
				Promise.resolve(server.dispatchNotification(method, call)).catch(
					(e) => {
						log.warn(`proxy cap notification ${method} failed`, e);
					},
				);
				return;
			}
			if (trackPromise && !this.#promises.has(`${senderKey}:${rid}`)) {
				this.#promises.set(`${senderKey}:${rid}`, {
					kind: 'pending',
					callerKey: senderKey,
					callerBytes: senderBytes,
					queued: [],
					argWaiters: [],
				});
			}
			this.#runCapRequest(
				server,
				method,
				true,
				senderKey,
				rid,
				bulk,
				trackPromise,
				call,
				ownerCap,
			);
			return;
		}
		if (flags.kind === 'request' && rid !== null) {
			if (trackPromise && !this.#promises.has(`${senderKey}:${rid}`)) {
				this.#promises.set(`${senderKey}:${rid}`, {
					kind: 'pending',
					callerKey: senderKey,
					callerBytes: senderBytes,
					queued: [],
					argWaiters: [],
				});
			}
			const effectiveBulk = bulk || (flags.bulk ?? false);
			this.#runCapRequest(
				server,
				method,
				flags.cancel,
				senderKey,
				rid,
				effectiveBulk,
				trackPromise,
				call,
				ownerCap,
			);
			return;
		}
		if (flags.kind === 'notification' && rid === null) {
			const running = (async () => {
				try {
					await server.dispatchNotification(method, call);
				} catch (e) {
					log.warn(
						`capability notification handler ${server.interfaceName}/${method} failed`,
						e,
					);
				}
			})();
			return flags.blocking ? running : undefined;
		}
		if (rid === null) {
			log.warn(
				`${server.interfaceName}/${method} is a request, but was sent as a notification`,
			);
			return;
		}
		const protoErr: WireErrorTy = {
			kind: 'failure',
			value: { kind: 'protocol', value: 'method is a notification' },
		};
		if (trackPromise) {
			this.#failPromiseSlot(senderKey, rid, protoErr);
		}
		this.#respondWireError(rid, senderKey, bulk, protoErr, ownerCap);
	}

	#runCapRequest(
		server: DynCapServer,
		method: number,
		cancellable: boolean,
		senderKey: Key,
		rid: number,
		bulk: boolean,
		trackPromise: boolean,
		call: DynCall,
		ownerCap: CapId | null,
	): void {
		const controller = new AbortController();
		const runKey = `${rid}:${senderKey}`;
		const entry: RunningEntry = {
			senderKey,
			rid,
			bulk,
			trackPromise,
			ownerCap,
			controller,
		};
		if (cancellable || ownerCap !== null) {
			this.#running.set(runKey, entry);
		}
		if (ownerCap !== null) {
			this.#exportedCaps.get(`${senderKey}:${ownerCap}`)
				?.scopedRequests.add(runKey);
		}
		(async () => {
			let caught: unknown;
			let failed = false;
			let encoded: Encoded | null = null;
			try {
				encoded = await server.dispatchRequest(method, call, controller.signal);
			} catch (e) {
				failed = true;
				caught = e;
			}
			if (this.#running.get(runKey) === entry) {
				this.#running.delete(runKey);
			}
			if (ownerCap !== null) {
				this.#exportedCaps.get(`${senderKey}:${ownerCap}`)
					?.scopedRequests.delete(runKey);
			}
			if (controller.signal.aborted || this.#closed) {
				for (const [, cleanup] of encoded?.parked ?? []) {
					cleanup();
				}
				if (encoded !== null) {
					runAfterSend(encoded);
				}
				disposePromiseCaps(encoded);
				if (trackPromise) {
					this.#failPromiseSlot(
						senderKey,
						rid,
						{ kind: 'failure', value: { kind: 'cancelled' } },
					);
				}
				return;
			}
			const lane = internal.responseLane(
				this.#meKey,
				senderKey,
				rid,
				bulk,
				ownerCap,
			);
			if (!failed && encoded !== null) {
				const promiseCaps = encoded.promiseCaps;
				encoded.promiseCaps = undefined;
				this.#registerResources(senderKey, encoded.parked);
				this.#startPumps(encoded.pumps, this.#closeAbort.signal);
				this.#deliver(senderKey, internal.responseOk(rid, encoded.body, bulk), {
					lane,
				});
				runAfterSend(encoded);
				if (trackPromise) {
					this.#resolvePromiseSlot(senderKey, rid, promiseCaps ?? []);
				} else if (promiseCaps !== undefined) {
					for (const [, h] of promiseCaps) {
						h.dispose();
					}
				}
			} else {
				disposePromiseCaps(encoded);
				const encodedErr = encodeHandlerError(
					rid,
					caught,
					server.errorEncoders(method),
					bulk,
				);
				this.#deliver(senderKey, encodedErr.packet, { lane });
				if (trackPromise) {
					this.#failPromiseSlot(senderKey, rid, encodedErr.wireError);
				}
			}
		})();
	}

	#resolvePromiseSlot(
		callerKey: Key,
		rid: number,
		entries: Array<[number[], CapHandle]>,
	): void {
		const key = `${callerKey}:${rid}`;
		const slot = this.#promises.get(key);
		if (slot === undefined || slot.kind !== 'pending') {
			for (const [, h] of entries) {
				h.dispose();
			}
			return;
		}
		const caps = new Map<string, CapHandle>();
		for (const [path, handle] of entries) {
			const pk = pathKey(path);
			const prev = caps.get(pk);
			prev?.dispose();
			caps.set(pk, handle);
		}
		this.#promises.set(key, { kind: 'resolved', callerKey, caps });
		for (const [path, waiter] of slot.argWaiters) {
			const handle = caps.get(pathKey(path));
			if (handle !== undefined) {
				waiter.resolve(handle.retain());
			} else {
				waiter.fail('missing capability at promise path');
			}
		}
		for (const q of slot.queued) {
			const handle = caps.get(pathKey(q.path));
			if (handle === undefined) {
				const wireErr = brokenWireError('missing capability at promise path');
				if (q.trackPromise && q.rid !== null) {
					this.#failPromiseSlot(callerKey, q.rid, wireErr);
				}
				if (q.rid !== null) {
					this.#respondWireError(q.rid, callerKey, q.bulk, wireErr);
				}
				continue;
			}
			this.#dispatchCapHandle(
				handle,
				callerKey,
				slot.callerBytes,
				q.method,
				q.rid,
				q.bulk,
				q.trackPromise,
				q.body,
			);
		}
	}

	#failPromiseSlot(callerKey: Key, rid: number, error: WireErrorTy): void {
		const key = `${callerKey}:${rid}`;
		const slot = this.#promises.get(key);
		if (slot === undefined) {
			this.#promises.set(key, { kind: 'failed', callerKey, error });
			return;
		}
		if (slot.kind !== 'pending') {
			return;
		}
		this.#promises.set(key, { kind: 'failed', callerKey, error });
		for (const [, waiter] of slot.argWaiters) {
			waiter.fail(error);
		}
		for (const q of slot.queued) {
			if (q.rid !== null) {
				this.#respondWireError(q.rid, callerKey, q.bulk, error);
				if (q.trackPromise) {
					this.#failPromiseSlot(callerKey, q.rid, error);
				}
			}
		}
	}

	#cleanupPromiseSlot(slot: PromiseSlot, error: WireErrorTy): void {
		if (slot.kind === 'resolved') {
			for (const h of slot.caps.values()) {
				h.dispose();
			}
			slot.caps.clear();
		} else if (slot.kind === 'pending') {
			for (const [, waiter] of slot.argWaiters) {
				waiter.fail(error);
			}
			for (const q of slot.queued) {
				if (q.rid !== null && q.trackPromise) {
					this.#failPromiseSlot(slot.callerKey, q.rid, error);
				}
			}
		}
	}

	#runRequest(
		endpoint: {
			cancellable: boolean;
			errorEncoders: ReadonlyMap<number, ErrorEncoder>;
			handler: RequestHandler<A>;
		},
		sender: A,
		senderKey: Key,
		rid: number,
		bulk: boolean,
		trackPromise: boolean,
		call: Call<A>,
	): void {
		const controller = new AbortController();
		const runKey = `${rid}:${senderKey}`;
		const entry: RunningEntry = {
			senderKey,
			rid,
			bulk,
			trackPromise,
			ownerCap: null,
			controller,
		};
		if (endpoint.cancellable) {
			this.#running.set(runKey, entry);
		}
		(async () => {
			let caught: unknown;
			let failed = false;
			let encoded: Encoded | null = null;
			try {
				encoded = await endpoint.handler(sender, call, controller.signal);
			} catch (e) {
				failed = true;
				caught = e;
			}
			if (this.#running.get(runKey) === entry) {
				this.#running.delete(runKey);
			}
			if (controller.signal.aborted || this.#closed) {
				for (const [, cleanup] of encoded?.parked ?? []) {
					cleanup();
				}
				if (encoded !== null) {
					runAfterSend(encoded);
				}
				disposePromiseCaps(encoded);
				if (trackPromise) {
					this.#failPromiseSlot(
						senderKey,
						rid,
						{ kind: 'failure', value: { kind: 'cancelled' } },
					);
				}
				return;
			}
			const lane = internal.responseLane(this.#meKey, senderKey, rid, bulk);
			if (!failed && encoded !== null) {
				const promiseCaps = encoded.promiseCaps;
				encoded.promiseCaps = undefined;
				this.#registerResources(senderKey, encoded.parked);
				this.#startPumps(encoded.pumps, this.#closeAbort.signal);
				this.#deliver(senderKey, internal.responseOk(rid, encoded.body, bulk), {
					lane,
				});
				runAfterSend(encoded);
				if (trackPromise) {
					this.#resolvePromiseSlot(senderKey, rid, promiseCaps ?? []);
				} else if (promiseCaps !== undefined) {
					for (const [, h] of promiseCaps) {
						h.dispose();
					}
				}
			} else {
				disposePromiseCaps(encoded);
				const encodedErr = encodeHandlerError(
					rid,
					caught,
					endpoint.errorEncoders,
					bulk,
				);
				this.#deliver(senderKey, encodedErr.packet, { lane });
				if (trackPromise) {
					this.#failPromiseSlot(senderKey, rid, encodedErr.wireError);
				}
			}
		})();
	}

	#handleResponse(from: Key, id: number, status: ResponseStatus.Ty): void {
		const pending = this.#responses.get(id);
		if (pending === undefined) {
			log.warn(`response for unknown or completed request ${id}`);
			return;
		}
		const isFailure = status.kind === 'failed';
		if (!isFailure && pending.target !== from) {
			log.warn(`response to ${id} came from another peer`);
			return;
		}
		this.#responses.delete(id);
		switch (status.kind) {
			case 'ok':
				pending.complete({ ok: status.value });
				return;
			case 'thrown':
				pending.complete({
					error: pending.raw
						? new RawThrownError(
							status.value.id,
							status.value.name,
							status.value.message,
							status.value.body,
						)
						: decodeThrownError(status.value, pending.errorDecoders),
					wireError: { kind: 'thrown', value: status.value },
				});
				return;
			case 'failed':
				pending.complete({
					error: internal.failureToRpcError(status.value),
					wireError: { kind: 'failure', value: status.value },
				});
				return;
		}
	}
}

export { closeStream };
