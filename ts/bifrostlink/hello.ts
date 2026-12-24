import { Input, Output } from '@deltarocks/pds-bytes-runtime';
import * as Header from './hello_wire/HelloHeader.ts';
import * as LinkMessage from './hello_wire/LinkMessage.ts';
import { log } from './log.ts';
import type { AddressCodec, Port } from './rpc.ts';

const PREFIX = new Uint8Array([0x60, 0x42, 0x46, 0x52, 0x4c]);
const VERSION = 1;
const MAX_STEPS = 16;
const PATIENCE_MS = 10_000;
const LAST_WORDS_MS = 1000;

/** Accepts whoever is at the other end of the transport. */
export const TRUSTED = 'none';

export type Role = 'initiator' | 'responder';

export interface Transport {
	seal(message: Uint8Array): Uint8Array;
	open(sealed: Uint8Array): Uint8Array;
}

export interface Outcome {
	/** What was proven about the peer, as its key. */
	key?: Uint8Array;
	/** Applied to everything after the steps. */
	transport?: Transport;
}

export type Step =
	| { send: Uint8Array; finished?: undefined }
	| { send?: Uint8Array; finished: Outcome };

/** One run of a method. What it throws is the reason for which the peer is refused, and told to it. */
export interface Exchange {
	/** The initiator begins, so that only its first call gets `null`. */
	step(received: Uint8Array | null): Step | Promise<Step>;
}

/** A way in which peers prove who they are. */
export interface Method {
	/** The same on both sides, and another one if anything about the steps changes. */
	readonly name: string;
	/** Has to make sure that the peer was given the same prologue. */
	start(role: Role, prologue: Uint8Array): Exchange;
}

/** What is known about the peer besides its address. */
export interface Proof {
	/** Missing if the transport was trusted. */
	method?: string;
	key?: Uint8Array;
}

/** A transport whose ends know each other, for `Rpc.addLink`. */
export interface Link<A> {
	readonly me: A;
	readonly peer: A;
	readonly proof: Proof;
	readonly port: Port;
}

export interface HelloOptions<A> {
	codec: AddressCodec<A>;
	/** How this side is willing to link, best first. */
	methods: ReadonlyArray<Method | typeof TRUSTED>;
	/** How long the peer may take for each message, 10 seconds by default. */
	patienceMs?: number;
}

export interface ConnectOptions<A> extends HelloOptions<A> {
	/** The address to ask for. The peer chooses one without it. */
	me?: A;
}

export interface AcceptOptions<A> extends HelloOptions<A> {
	me: A;
	/**
	 * Decides which address the peer gets, given the one it asks for. What it throws is the reason
	 * for a refusal, and told to the peer.
	 */
	admit(proof: Proof, asked: A | undefined): A;
}

export type HelloErrorCode =
	| 'closed'
	| 'timed_out'
	| 'refused'
	| 'unacceptable';

export class HelloError extends Error {
	override name = 'HelloError';

	constructor(readonly code: HelloErrorCode, readonly reason: string) {
		super(reason);
	}
}

function unacceptable(reason: string): HelloError {
	return new HelloError('unacceptable', reason);
}

function refusing<T>(run: () => T): T {
	try {
		return run();
	} catch (e) {
		throw unacceptable(e instanceof Error ? e.message : String(e));
	}
}

async function refusingAsync<T>(run: () => T | Promise<T>): Promise<T> {
	try {
		return await run();
	} catch (e) {
		throw unacceptable(e instanceof Error ? e.message : String(e));
	}
}

type Message = NonNullable<LinkMessage.Ty['message']>;

function encode(message: Message): Uint8Array {
	const output = new Output();
	output.write(PREFIX);
	LinkMessage.serialize_bytes({ message }, output);
	return output.into_inner();
}

function decode(message: Uint8Array): Message | undefined {
	if (!PREFIX.every((byte, i) => message[i] === byte)) {
		return undefined;
	}
	try {
		const input = new Input(message.subarray(PREFIX.length));
		return LinkMessage.deserialize_bytes(input).message;
	} catch {
		return undefined;
	}
}

function same(a: Uint8Array, b: Uint8Array): boolean {
	return a.length === b.length && a.every((byte, i) => byte === b[i]);
}

function encodeAddress<A>(codec: AddressCodec<A>, address: A): Uint8Array {
	const output = new Output();
	codec.encode(address, output);
	return output.into_inner();
}

function decodeAddress<A>(codec: AddressCodec<A>, address: Uint8Array): A {
	const input = new Input(address);
	const decoded = refusing(() => codec.decode(input));
	if (input.remaining() > 0) {
		throw unacceptable("the address can't be read");
	}
	return decoded;
}

function writeHeader(
	role: Role,
	me: Uint8Array | undefined,
	methods: string[],
): Uint8Array {
	const output = new Output();
	Header.serialize_bytes({
		responder: role === 'responder',
		oldest: VERSION,
		newest: VERSION,
		me,
		methods,
	}, output);
	return output.into_inner();
}

function readHeader(bytes: Uint8Array, role: Role): Header.Ty {
	const header = refusing(() => Header.deserialize_bytes(new Input(bytes)));
	if (header.responder !== (role === 'responder')) {
		throw unacceptable('both sides have the same role');
	}
	if (header.oldest > VERSION || header.newest < VERSION) {
		throw unacceptable(
			`it speaks the versions ${header.oldest} to ${header.newest}, and this side ${VERSION}`,
		);
	}
	return header;
}

function nameOf(method: Method | typeof TRUSTED): string {
	return method === TRUSTED ? TRUSTED : method.name;
}

async function within<T>(promise: Promise<T>, ms: number): Promise<T> {
	let timer: ReturnType<typeof setTimeout> | undefined;
	const late = new Promise<never>((_, reject) => {
		timer = setTimeout(
			() => reject(new HelloError('timed_out', 'the peer took too long')),
			ms,
		);
	});
	try {
		return await Promise.race([promise, late]);
	} finally {
		clearTimeout(timer);
	}
}

class Wire {
	readonly #reader: ReadableStreamDefaultReader<Uint8Array>;
	readonly #writer: WritableStreamDefaultWriter<Uint8Array>;
	readonly #patienceMs: number;

	constructor(readonly port: Port, patienceMs: number | undefined) {
		this.#reader = port.readable.getReader();
		this.#writer = port.writable.getWriter();
		this.#writer.closed.catch(() => {});
		this.#patienceMs = patienceMs ?? PATIENCE_MS;
	}

	/** Doesn't wait, since the peer may send something too before it reads. */
	sendRaw(message: Uint8Array): void {
		this.#writer.write(message).catch(() => {});
	}

	send(message: Message): void {
		this.sendRaw(encode(message));
	}

	async receiveRaw(): Promise<Uint8Array> {
		const closed = () =>
			new HelloError(
				'closed',
				'the transport was closed before the link was made',
			);
		const read = this.#reader.read().catch(() => {
			throw closed();
		});
		read.catch(() => {});
		const { value, done } = await within(read, this.#patienceMs);
		if (done) {
			throw closed();
		}
		return value;
	}

	async receive(): Promise<Message> {
		const message = decode(await this.receiveRaw());
		if (message === undefined) {
			throw unacceptable("a message isn't a part of the hello");
		}
		if (message.kind === 'refused') {
			throw new HelloError('refused', message.value);
		}
		return message;
	}

	async receiveHello() {
		const message = await this.receive();
		if (message.kind !== 'hello') {
			throw unacceptable("it didn't say hello");
		}
		return message.value;
	}

	/** Goes on until the own side of the method is finished. */
	async exchange(
		exchange: Exchange,
		received: Uint8Array | undefined,
	): Promise<Outcome> {
		for (let count = 0; count < MAX_STEPS; count++) {
			let theirs = received;
			received = undefined;
			if (theirs === undefined) {
				const message = await this.receive();
				if (message.kind !== 'step') {
					throw unacceptable("it didn't go on with the method");
				}
				theirs = message.value;
			}
			const step = await refusingAsync(() => exchange.step(theirs));
			if (step.send !== undefined) {
				this.send({ kind: 'step', value: step.send });
			}
			if (step.finished !== undefined) {
				return step.finished;
			}
		}
		throw unacceptable('the method has too many steps');
	}

	sendReady(
		responderHeader: Uint8Array,
		you: Uint8Array | undefined,
		transport: Transport | undefined,
	): void {
		const message = encode({
			kind: 'ready',
			value: { responder_header: responderHeader, you },
		});
		this.sendRaw(
			transport === undefined
				? message
				: refusing(() => transport.seal(message)),
		);
	}

	async receiveReady(
		responderHeader: Uint8Array,
		transport: Transport | undefined,
	): Promise<Uint8Array | undefined> {
		const raw = await this.receiveRaw();
		let message = decode(raw);
		if (message?.kind === 'refused') {
			throw new HelloError('refused', message.value);
		}
		if (transport !== undefined) {
			message = decode(refusing(() => transport.open(raw)));
		}
		if (message?.kind !== 'ready') {
			throw unacceptable("it isn't ready after the last step");
		}
		if (!same(message.value.responder_header, responderHeader)) {
			throw unacceptable('the hello was changed on the way');
		}
		return message.value.you;
	}

	/** Tells the peer why, and lets the transport deliver it. */
	async close(error: unknown): Promise<void> {
		if (error instanceof HelloError) {
			if (error.code === 'unacceptable' || error.code === 'timed_out') {
				this.send({ kind: 'refused', value: error.reason });
			}
		}
		const closed = this.#writer.close();
		closed.catch(() => {});
		await within(closed, LAST_WORDS_MS).catch(() => {
			this.#writer.abort().catch(() => {});
		});
		this.#reader.cancel().catch(() => {});
	}

	into(transport: Transport | undefined): Port {
		if (transport === undefined) {
			this.#reader.releaseLock();
			this.#writer.releaseLock();
			return this.port;
		}
		const reader = this.#reader;
		const writer = this.#writer;
		return {
			readable: new ReadableStream<Uint8Array>({
				async pull(controller) {
					const { value, done } = await reader.read();
					if (done) {
						controller.close();
						return;
					}
					try {
						controller.enqueue(transport.open(value));
					} catch (e) {
						log.warn("a message can't be opened, closing the link", e);
						reader.cancel().catch(() => {});
						writer.abort().catch(() => {});
						controller.close();
					}
				},
				cancel: (reason) => reader.cancel(reason),
			}, { highWaterMark: 0 }),
			writable: new WritableStream<Uint8Array>({
				write: (message) => writer.write(transport.seal(message)),
				close: () => writer.close(),
				abort: (reason) => writer.abort(reason),
			}),
		};
	}
}

type Agreed<A> = {
	me: A;
	peer: A;
	proof: Proof;
	transport: Transport | undefined;
};

async function meet<A>(
	port: Port,
	options: HelloOptions<A>,
	agree: (wire: Wire) => Promise<Agreed<A>>,
): Promise<Link<A>> {
	const wire = new Wire(port, options.patienceMs);
	try {
		const { me, peer, proof, transport } = await agree(wire);
		return { me, peer, proof, port: wire.into(transport) };
	} catch (e) {
		await wire.close(e);
		throw e;
	}
}

/** Greets the peer at the other end, which has to `accept`. */
export function connect<A>(
	port: Port,
	options: ConnectOptions<A>,
): Promise<Link<A>> {
	return meet(port, options, (wire) => initiate(wire, options));
}

/** Answers a peer that wants to `connect`. */
export function accept<A>(
	port: Port,
	options: AcceptOptions<A>,
): Promise<Link<A>> {
	return meet(port, options, (wire) => respond(wire, options));
}

async function begin(method: Method, header: Uint8Array) {
	const exchange = refusing(() => method.start('initiator', header));
	const step = await refusingAsync(() => exchange.step(null));
	return {
		exchange,
		first: step.send ?? new Uint8Array(0),
		finished: step.finished,
	};
}

async function initiate<A>(
	wire: Wire,
	options: ConnectOptions<A>,
): Promise<Agreed<A>> {
	const { codec, methods } = options;
	const me = options.me === undefined
		? undefined
		: encodeAddress(codec, options.me);
	const header = writeHeader('initiator', me, methods.map(nameOf));
	const best = methods[0];
	let begun = best === undefined || best === TRUSTED
		? undefined
		: await begin(best, header);
	wire.send({ kind: 'hello', value: { header, step: begun?.first } });

	const answer = await wire.receiveHello();
	const theirs = readHeader(answer.header, 'responder');
	const chosen = theirs.methods?.length === 1
		? methods.findIndex((method) => nameOf(method) === theirs.methods![0])
		: -1;
	if (chosen < 0) {
		throw unacceptable("it chose a method that wasn't offered");
	}
	const method = methods[chosen];

	let outcome: Outcome = {};
	if (method !== TRUSTED) {
		let step = answer.step;
		if (begun === undefined || chosen !== 0) {
			begun = await begin(method, header);
			wire.send({ kind: 'step', value: begun.first });
			step = undefined;
		}
		outcome = begun.finished ?? await wire.exchange(begun.exchange, step);
	}

	wire.sendReady(answer.header, undefined, outcome.transport);
	const given = await wire.receiveReady(answer.header, outcome.transport);
	if (given === undefined) {
		throw unacceptable('it gave this side no address');
	}
	if (theirs.me === undefined) {
		throw unacceptable("it didn't say its address");
	}
	return {
		me: decodeAddress(codec, given),
		peer: decodeAddress(codec, theirs.me),
		proof: proofOf(method, outcome),
		transport: outcome.transport,
	};
}

function proofOf(method: Method | typeof TRUSTED, outcome: Outcome): Proof {
	return method === TRUSTED ? {} : { method: method.name, key: outcome.key };
}

async function respond<A>(
	wire: Wire,
	options: AcceptOptions<A>,
): Promise<Agreed<A>> {
	const { codec, methods } = options;
	const hello = await wire.receiveHello();
	const theirs = readHeader(hello.header, 'initiator');
	const asked = theirs.me === undefined
		? undefined
		: decodeAddress(codec, theirs.me);
	const offered = theirs.methods ?? [];
	const at = offered.findIndex((name) =>
		methods.some((method) => nameOf(method) === name)
	);
	const method = methods.find((method) => nameOf(method) === offered[at]);
	if (method === undefined) {
		throw unacceptable('it offers no method that this side accepts');
	}
	const me = encodeAddress(codec, options.me);
	const header = writeHeader('responder', me, [nameOf(method)]);

	let outcome: Outcome = {};
	if (method === TRUSTED) {
		wire.send({ kind: 'hello', value: { header } });
	} else {
		const exchange = refusing(() => method.start('responder', hello.header));
		let first: Step | undefined;
		if (at === 0) {
			const step = hello.step;
			if (step === undefined) {
				throw unacceptable('the first step is missing');
			}
			first = await refusingAsync(() => exchange.step(step));
		}
		wire.send({ kind: 'hello', value: { header, step: first?.send } });
		outcome = first?.finished ?? await wire.exchange(exchange, undefined);
	}

	const proof = proofOf(method, outcome);
	const peer = refusing(() => options.admit(proof, asked));
	const you = encodeAddress(codec, peer);
	if (same(you, me)) {
		throw unacceptable('both sides have the same address');
	}
	wire.sendReady(header, you, outcome.transport);
	await wire.receiveReady(header, outcome.transport);
	return { me: options.me, peer, proof, transport: outcome.transport };
}
