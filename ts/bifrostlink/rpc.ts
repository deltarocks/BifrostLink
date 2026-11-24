import { type Input, Output } from '@deltarocks/pds-bytes-runtime';
import * as Header from './generated/Header.ts';
import * as internal from './internal.ts';
import { bytesOf, type Key, keyOf } from './key.ts';
import { log } from './log.ts';
import { CONTROL, Outbox } from './outbox.ts';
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
} from './pipe/mod.ts';
import {
	defaultSessionConfig,
	type Frame,
	type SessionConfig,
} from './pipe/session.ts';
import {
	type Cleanup,
	nextResourceId,
	type Parked,
	type ResourceId,
	withDecode,
	withEncode,
} from './resource.ts';
import { type RouteEvent, RouteSet } from './route.ts';
import { AsyncQueue, ByteReader, type Duplex } from './stream.ts';

export type Port = Duplex;

export interface AddressCodec<A> {
	encode(address: A, output: Output): void;
	decode(input: Input): A;
}

export class ResponseError extends Error {
	override name = 'ResponseError';
}

export class ListenerDeadError extends Error {
	override name = 'ListenerDeadError';
	constructor(message = 'listener for your request has been dead') {
		super(message);
	}
}

export type Encoded = { body: Uint8Array; parked: Parked };

export type RequestHandler<A> = (
	from: A,
	call: Call<A>,
	signal: AbortSignal,
) => Promise<Encoded> | Encoded;

export type NotificationHandler<A> = (
	from: A,
	call: Call<A>,
) => Promise<void> | void;

export type DatagramHandler<A> = (from: A, payload: Uint8Array) => void;

export type RpcOptions = {
	sessionConfig?: Partial<SessionConfig>;
};

type Endpoint<A> =
	| { kind: 'request'; cancellable: boolean; handler: RequestHandler<A> }
	| {
		kind: 'notification';
		blocking: boolean;
		handler: NotificationHandler<A>;
	};

type Completion = { ok: Uint8Array } | { error: Error };

type PendingResponse = {
	target: Key;
	complete: (result: Completion) => void;
};

type OfferedPipe = { peer: Key; outcome: AsyncQueue<Outcome> };

type PendingSession = {
	peer: Key;
	hint: string;
	accept: (stream: PipeStream) => void;
};

type SessionEntry = { peer: Key; shared: Shared; stop: () => void };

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
	serialize: (output: Output) => void,
): Encoded {
	const { result, parked } = withEncode(destination, () => {
		const output = new Output();
		serialize(output);
		return output.into_inner();
	});
	return { body: result, parked };
}

class Connection {
	readonly outbox = new Outbox();
	#reader: ReadableStreamDefaultReader<Uint8Array>;
	#writer: WritableStreamDefaultWriter<Uint8Array>;
	#closed = false;

	constructor(
		readonly key: Key,
		port: Port,
		onMessage: (message: Uint8Array) => Promise<void>,
		onEnd: (connection: Connection) => void,
	) {
		this.outbox.onOverflow = () => {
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
					await onMessage(value);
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
					const message = await this.outbox.next();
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

export class Call<A> {
	readonly #rpc: Rpc<A>;
	readonly #fromKey: Key;
	readonly #fromBytes: Uint8Array;

	constructor(
		rpc: Rpc<A>,
		readonly from: A,
		fromKey: Key,
		fromBytes: Uint8Array,
		readonly body: Uint8Array,
	) {
		this.#rpc = rpc;
		this.#fromKey = fromKey;
		this.#fromBytes = fromBytes;
	}

	decode<T>(deserialize: (input: Input) => T): T {
		try {
			return this.#rpc.__decodeFrom(
				this.#fromKey,
				this.#fromBytes,
				this.body,
				deserialize,
			);
		} catch (e) {
			log.warn('malformed message', this.from, e);
			throw e;
		}
	}

	encode(serialize: (output: Output) => void): Encoded {
		return encodeWith(this.#fromBytes, serialize);
	}
}

export class Remote<A> {
	constructor(readonly rpc: Rpc<A>, readonly address: A) {}

	waitForConnection(): Promise<void> {
		return this.rpc.waitForConnectionTo(this.address);
	}

	request<T>(
		service: number,
		method: bigint,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		signal?: AbortSignal,
	): Promise<T> {
		return this.rpc.__request(
			this.address,
			service,
			method,
			serialize,
			deserialize,
			signal,
		);
	}

	notify(
		service: number,
		method: bigint,
		serialize: (output: Output) => void,
	): void {
		this.rpc.__notify(this.address, service, method, serialize);
	}

	datagram(channel: bigint, payload: Uint8Array): boolean {
		return this.rpc.__datagram(this.address, channel, payload);
	}

	pipe(hint: string): Promise<[Pipe, PipeAccept]> {
		return this.rpc.__pipe(this.address, hint);
	}
}

export class Rpc<A> {
	readonly #codec: AddressCodec<A>;
	readonly #me: A;
	readonly #meBytes: Uint8Array;
	readonly #meKey: Key;
	readonly #set: RouteSet<Key>;
	#connections = new Map<Key, Connection>();
	#services = new Map<number, string>();
	#endpoints = new Map<string, Endpoint<A>>();
	#running = new Map<string, AbortController>();
	#responses = new Map<number, PendingResponse>();
	#lastRequestId = 0;
	#resources = new Map<ResourceId, { holder: Key; cleanup: Cleanup }>();
	#parked = new Map<Key, Uint8Array[]>();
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
	#datagrams = new Map<bigint, DatagramHandler<A>>();
	#sessionConfig: SessionConfig;
	#incoming: Array<[Key, Uint8Array, () => void]> = [];
	#processing = false;
	#closed = false;
	readonly #host: SessionHost;

	constructor(me: A, codec: AddressCodec<A>, options: RpcOptions = {}) {
		this.#codec = codec;
		this.#me = me;
		this.#meBytes = this.#encodeAddress(me);
		this.#meKey = keyOf(this.#meBytes);
		this.#set = new RouteSet(this.#meKey);
		this.#services.set(internal.ID, internal.NAME);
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
			},
			pipeFrame: (peer, id, fromOfferer, frame) =>
				internal.pipeFrame(
					this.#meBytes,
					bytesOf(peer),
					id,
					fromOfferer,
					frame,
				),
		};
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

	remote(address: A): Remote<A> {
		return new Remote(this, address);
	}

	addDirect(to: A, port: Port, rtt = 0): void {
		if (this.#closed) {
			throw new Error('rpc is closed');
		}
		const key = keyOf(this.#encodeAddress(to));
		if (this.#connections.has(key)) {
			log.warn('connection is already added', to);
			return;
		}
		const connection = new Connection(
			key,
			port,
			(message) => this.#enqueue(key, message),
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

	#connectionEnded(connection: Connection): void {
		if (this.#connections.get(connection.key) === connection) {
			this.#removeDirect(connection.key);
		}
	}

	waitForConnectionTo(address: A): Promise<void> {
		const key = keyOf(this.#encodeAddress(address));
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
			waiters.add({ resolve, reject });
		});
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

	#registerEndpoint(service: number, method: bigint, endpoint: Endpoint<A>) {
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
		method: bigint,
		cancellable: boolean,
		handler: RequestHandler<A>,
	): void {
		this.#registerEndpoint(service, method, {
			kind: 'request',
			cancellable,
			handler,
		});
	}

	registerNotification(
		service: number,
		method: bigint,
		blocking: boolean,
		handler: NotificationHandler<A>,
	): void {
		this.#registerEndpoint(service, method, {
			kind: 'notification',
			blocking,
			handler,
		});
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
		for (const pending of responses) {
			pending.complete({ error: new ListenerDeadError('rpc is closed') });
		}
		for (const controller of this.#running.values()) {
			controller.abort(new Error('rpc is closed'));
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
	}

	[Symbol.dispose](): void {
		this.close();
	}

	__decodeFrom<T>(
		fromKey: Key,
		fromBytes: Uint8Array,
		body: Uint8Array,
		deserialize: (input: Input) => T,
	): T {
		return withDecode(
			this.#makeDrop(fromKey, fromBytes),
			this.#pipeHost(fromKey, fromBytes),
			() => internal.decodeBody(body, deserialize),
		);
	}

	__request<T>(
		to: A,
		service: number,
		method: bigint,
		serialize: (output: Output) => void,
		deserialize: (input: Input) => T,
		signal?: AbortSignal,
	): Promise<T> {
		if (this.#closed) {
			return Promise.reject(new Error('rpc is closed'));
		}
		if (signal?.aborted) {
			return Promise.reject(signal.reason);
		}
		const toBytes = this.#encodeAddress(to);
		const toKey = keyOf(toBytes);
		let encoded: Encoded;
		try {
			encoded = encodeWith(toBytes, serialize);
		} catch (e) {
			return Promise.reject(e);
		}
		let id: number;
		do {
			this.#lastRequestId = this.#lastRequestId % MAX_REQUEST_ID + 1;
			id = this.#lastRequestId;
		} while (this.#responses.has(id));
		return new Promise<T>((resolve, reject) => {
			const onAbort = () => {
				if (this.#responses.delete(id)) {
					this.#deliver(
						toKey,
						internal.cancelRequest(this.#meBytes, toBytes, id),
					);
					reject(signal!.reason);
				}
			};
			this.#responses.set(id, {
				target: toKey,
				complete: (result) => {
					signal?.removeEventListener('abort', onAbort);
					if ('error' in result) {
						reject(result.error);
						return;
					}
					try {
						resolve(this.__decodeFrom(toKey, toBytes, result.ok, deserialize));
					} catch (e) {
						reject(e);
					}
				},
			});
			signal?.addEventListener('abort', onAbort, { once: true });
			const message = internal.request(
				this.#meBytes,
				toBytes,
				service,
				method,
				id,
				encoded.body,
			);
			this.#registerResources(toKey, encoded.parked);
			this.#deliver(toKey, message);
		});
	}

	__notify(
		to: A,
		service: number,
		method: bigint,
		serialize: (output: Output) => void,
	): void {
		if (this.#closed) {
			throw new Error('rpc is closed');
		}
		const toBytes = this.#encodeAddress(to);
		const toKey = keyOf(toBytes);
		const encoded = encodeWith(toBytes, serialize);
		const message = internal.request(
			this.#meBytes,
			toBytes,
			service,
			method,
			null,
			encoded.body,
		);
		this.#registerResources(toKey, encoded.parked);
		this.#deliver(toKey, message);
	}

	__datagram(to: A, channel: bigint, payload: Uint8Array): boolean {
		const toBytes = this.#encodeAddress(to);
		const outbox = this.#outboxFor(keyOf(toBytes));
		if (outbox === null) {
			return false;
		}
		const message = internal.datagramMessage(
			this.#meBytes,
			toBytes,
			channel,
			payload,
		);
		return outbox.tryPushBulk(
			internal.datagramFlow(this.#meBytes, toBytes),
			message,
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
		const id = nextResourceId();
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

	#forgetPipe(id: ResourceId): boolean {
		this.#offeredPipes.get(id)?.outcome.close();
		this.#offeredPipes.delete(id);
		return this.#pendingSessions.delete(id);
	}

	#makeDrop(
		ownerKey: Key,
		ownerBytes: Uint8Array,
	): (id: ResourceId) => Cleanup {
		return (id) => () => {
			if (this.#closed) {
				return;
			}
			this.#deliver(
				ownerKey,
				internal.resourceDropped(this.#meBytes, ownerBytes, id),
			);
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
						? internal.pipeConnected(this.#meBytes, peerBytes, id, result.ok)
						: internal.pipeFailed(this.#meBytes, peerBytes, id, result.error),
				);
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

	#deliver(to: Key, message: Uint8Array): void {
		if (this.#closed) {
			return;
		}
		const outbox = this.#outboxFor(to);
		if (outbox === null || !this.#sendParked(to, outbox)) {
			this.#park(to, message);
			return;
		}
		if (!outbox.push(message, CONTROL)) {
			this.#park(to, message);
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
			if (!outbox.push(held[0], CONTROL)) {
				this.#parked.set(to, held);
				return false;
			}
			held.shift();
		}
		return true;
	}

	#park(to: Key, message: Uint8Array): void {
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
		for (const event of events) {
			switch (event.kind) {
				case 'reachable':
					this.#inbandCarrier(event.to, true);
					reachable.push(event.to);
					break;
				case 'unreachable':
					this.#onUnreachable(event.to);
					break;
				case 'advertise':
					this.#sendRoute(
						event.neighbor,
						internal.addForwarded(
							this.#meBytes,
							bytesOf(event.neighbor),
							bytesOf(event.to),
							event.rtt,
							event.path.map(bytesOf),
						),
					);
					break;
				case 'update':
					this.#sendRoute(
						event.neighbor,
						internal.updateForwarded(
							this.#meBytes,
							bytesOf(event.neighbor),
							bytesOf(event.to),
							event.rtt,
							event.path.map(bytesOf),
						),
					);
					break;
				case 'withdraw':
					this.#sendRoute(
						event.neighbor,
						internal.removeForwarded(
							this.#meBytes,
							bytesOf(event.neighbor),
							bytesOf(event.to),
						),
					);
					break;
			}
		}
		for (const to of reachable) {
			if (!this.#set.has(to)) {
				continue;
			}
			this.#flushParked(to);
			const waiters = this.#waiters.get(to);
			this.#waiters.delete(to);
			for (const waiter of waiters ?? []) {
				waiter.resolve();
			}
		}
	}

	#sendRoute(neighbor: Key, message: Uint8Array): void {
		const connection = this.#connections.get(neighbor);
		if (connection !== undefined && !connection.outbox.push(message, CONTROL)) {
			log.debug('route update lost: port closed');
		}
	}

	#onUnreachable(to: Key): void {
		this.#inbandCarrier(to, false);
		for (const [id, pending] of [...this.#responses]) {
			if (pending.target === to) {
				this.#responses.delete(id);
				pending.complete({ error: new ListenerDeadError() });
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
			internal.pipeFrame(this.#meBytes, bytesOf(source), id, !fromOfferer, {
				kind: 'reset',
				error: 'no such pipe',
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
				this.#apply(
					this.#set.advertised(
						source,
						keyOf(incoming.to),
						incoming.rtt,
						incoming.path.map(keyOf),
					),
				);
				return;
			case 'update_forwarded':
				this.#apply(
					this.#set.updated(
						source,
						keyOf(incoming.to),
						incoming.rtt,
						incoming.path.map(keyOf),
					),
				);
				return;
			case 'remove_forwarded':
				this.#apply(this.#set.withdrawn(source, keyOf(incoming.to)));
				return;
			case 'cancel_request': {
				const runKey = `${incoming.rid}:${source}`;
				this.#running.get(runKey)?.abort(new Error('request cancelled'));
				this.#running.delete(runKey);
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
		}
	}

	#enqueue(source: Key, message: Uint8Array): Promise<void> {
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

	#respond(
		rid: number,
		to: Key,
		toBytes: Uint8Array,
		error: string | null,
		body: Uint8Array,
	): void {
		this.#deliver(
			to,
			internal.response(rid, this.#meBytes, toBytes, error, body),
		);
	}

	#handle(packetSource: Key, message: Uint8Array): Promise<void> | undefined {
		let header: Header.Ty;
		try {
			header = internal.decodeBody(message, Header.deserialize);
		} catch (e) {
			log.warn('malformed incoming packet', e);
			return;
		}
		if (header.kind === 'response') {
			const response = header.value;
			const from = keyOf(response.from);
			const origin = keyOf(response.to);
			if (!this.#set.mayBeForwarderFor(packetSource, from)) {
				log.warn('response came through a peer which can not forward it');
				return;
			}
			if (origin === this.#meKey) {
				this.#completeResponse(
					from,
					Number(response.rid),
					response.error !== null
						? { error: new ResponseError(response.error) }
						: { ok: response.body },
				);
				return;
			}
			const forwarder = this.#forwarderFor(origin);
			if (forwarder === undefined) {
				log.warn('could not forward a response');
				return;
			}
			if (!forwarder.outbox.push(message, CONTROL)) {
				log.warn('failed to forward');
			}
			return;
		}
		const request = header.value;
		const senderKey = keyOf(request.sender);
		const receiverKey = keyOf(request.receiver);
		const rid = request.rid === null ? null : Number(request.rid);
		if (!this.#set.mayBeForwarderFor(packetSource, senderKey)) {
			log.warn('request came through a peer which can not forward it');
			return;
		}
		if (receiverKey !== this.#meKey) {
			const forwarder = this.#forwarderFor(receiverKey);
			if (forwarder === undefined) {
				if (rid !== null) {
					this.#respond(
						rid,
						senderKey,
						request.sender,
						'could not forward message: no connection',
						EMPTY,
					);
				}
				log.warn('could not forward a message');
				return;
			}
			if (internal.isDatagram(request.service, request.method)) {
				forwarder.outbox.tryPushBulk(
					internal.datagramFlow(request.sender, request.receiver),
					message,
				);
				return;
			}
			const lane = internal.forwardLane(
				request.service,
				request.method,
				request.sender,
				request.receiver,
				request.body,
			);
			if (!forwarder.outbox.push(message, lane)) {
				log.warn('failed to forward');
			}
			return;
		}
		let sender: A;
		try {
			sender = this.#decodeAddress(request.sender);
		} catch (e) {
			log.warn('malformed sender address', e);
			return;
		}
		const { service, method } = request;
		if (service === internal.ID) {
			if (rid !== null) {
				log.warn('peer sent a request to the internal service', sender);
				return;
			}
			let incoming: internal.Incoming;
			try {
				incoming = internal.decode(method, request.body);
			} catch (e) {
				log.warn('malformed internal notification', sender, e);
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
			request.sender,
			request.body,
		);
		if (endpoint?.kind === 'request' && rid !== null) {
			this.#runRequest(endpoint, sender, senderKey, request.sender, rid, call);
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
			this.#respond(
				rid,
				senderKey,
				request.sender,
				`no handler defined for ${hex(service)}/${method}`,
				EMPTY,
			);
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
		this.#respond(
			rid!,
			senderKey,
			request.sender,
			`${hex(service)}/${method} is a notification`,
			EMPTY,
		);
	}

	#runRequest(
		endpoint: { cancellable: boolean; handler: RequestHandler<A> },
		sender: A,
		senderKey: Key,
		senderBytes: Uint8Array,
		rid: number,
		call: Call<A>,
	): void {
		const controller = new AbortController();
		const runKey = `${rid}:${senderKey}`;
		if (endpoint.cancellable) {
			this.#running.set(runKey, controller);
		}
		(async () => {
			let error: string | null = null;
			let encoded: Encoded | null = null;
			try {
				encoded = await endpoint.handler(sender, call, controller.signal);
			} catch (e) {
				error = errorMessage(e);
			}
			if (this.#running.get(runKey) === controller) {
				this.#running.delete(runKey);
			}
			if (controller.signal.aborted || this.#closed) {
				for (const [, cleanup] of encoded?.parked ?? []) {
					cleanup();
				}
				return;
			}
			if (encoded !== null) {
				this.#registerResources(senderKey, encoded.parked);
				this.#respond(rid, senderKey, senderBytes, null, encoded.body);
			} else {
				this.#respond(rid, senderKey, senderBytes, error, EMPTY);
			}
		})();
	}

	#completeResponse(from: Key, id: number, data: Completion): void {
		const pending = this.#responses.get(id);
		if (pending === undefined) {
			log.warn(`completed already timed out request ${id}`);
			return;
		}
		if ('ok' in data && pending.target !== from) {
			log.warn(`response to ${id} came from another peer`);
			return;
		}
		this.#responses.delete(id);
		pending.complete(data);
	}
}

export { closeStream };
