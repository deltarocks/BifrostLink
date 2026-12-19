import * as linkErrors from '../errors/mod.ts';
import { Input, Output } from '@deltarocks/pds-bytes-runtime';
import * as PipeCarrierHello from '../generated/PipeCarrierHello.ts';
import { log } from '../log.ts';
import { CONTROL, type Outbox } from '../outbox.ts';
import type { ResourceId } from '../resource.ts';
import { ByteReader, frameBytes, readFrame } from '../stream.ts';
import * as frames from './frame.ts';
import type { PipeStream } from './host.ts';
import {
	type CarrierId,
	type Frame,
	Session,
	type SessionConfig,
} from './session.ts';

export const INBAND: CarrierId = 0;
export const INBAND_RANK = 128;
const LINGER = 2000;
const OPEN_RETRY = 5000;
const STREAM_QUEUE = 8;
const READ_CHUNK = 64 << 10;

export type Role = 'offerer' | 'connector';

export type CarrierOpen = {
	name: string;
	rank: number;
	open: () => Promise<PipeStream>;
};

export interface SessionHost {
	isClosed(): boolean;
	outboxFor(peer: string): Outbox | null;
	carriersToOpen(peer: string, hint: string): CarrierOpen[];
	carrierUsable(name: string, peer: string): boolean;
	removeSession(key: string): void;
	pipeFrame(
		id: ResourceId,
		fromOfferer: boolean,
		frame: Frame,
	): Uint8Array;
}

export type Link = {
	host: SessionHost;
	peer: string;
	id: ResourceId;
	role: Role;
	key: string;
	hint: string;
};

export function sessionKey(peer: string, id: ResourceId, role: Role): string {
	return `${role}:${id}:${peer}`;
}

type StreamCarrier = {
	name: string;
	queue: Frame[];
	closed: boolean;
	kick: () => void;
	stop: () => void;
};

export class Shared {
	session: Session;
	streams = new Map<CarrierId, StreamCarrier>();
	nextCarrier = INBAND;
	opening = new Set<string>();
	openFailed = new Map<string, number>();
	ended = false;
	#readWaiters: Array<() => void> = [];
	#writeWaiters: Array<() => void> = [];
	#wake: () => void = () => {};

	constructor(cfg: SessionConfig, now: number) {
		this.session = new Session(cfg, now);
	}

	setWake(wake: () => void): void {
		this.#wake = wake;
	}

	wake(): void {
		this.#wake();
	}

	update<R>(f: (shared: Shared) => R): R {
		const result = f(this);
		this.dispatch();
		this.#wake();
		return result;
	}

	dispatch(): void {
		const events = this.session.takeEvents();
		if (events.readable || events.closed) {
			const waiters = this.#readWaiters;
			this.#readWaiters = [];
			waiters.forEach((w) => w());
		}
		if (events.writable || events.closed) {
			const waiters = this.#writeWaiters;
			this.#writeWaiters = [];
			waiters.forEach((w) => w());
		}
	}

	#waitReadable(): Promise<void> {
		return new Promise((resolve) => this.#readWaiters.push(resolve));
	}

	#waitWritable(): Promise<void> {
		return new Promise((resolve) => this.#writeWaiters.push(resolve));
	}

	stream(): PipeStream {
		const readable = new ReadableStream<Uint8Array>({
			pull: async (controller) => {
				const buf = new Uint8Array(READ_CHUNK);
				while (true) {
					const read = this.update((s) =>
						s.session.read(buf, performance.now())
					);
					switch (read.kind) {
						case 'data':
							controller.enqueue(buf.slice(0, read.n));
							return;
						case 'eof':
							controller.close();
							return;
						case 'failed':
							controller.error(new Error(read.error));
							return;
						case 'blocked':
							await this.#waitReadable();
					}
				}
			},
			cancel: () => {
				this.update((s) => s.session.abandonRead());
			},
		}, { highWaterMark: 0 });
		const writable = new WritableStream<Uint8Array>({
			write: async (chunk) => {
				let offset = 0;
				while (offset < chunk.length) {
					const write = this.update((s) =>
						s.session.write(chunk.subarray(offset))
					);
					switch (write.kind) {
						case 'wrote':
							offset += write.n;
							break;
						case 'blocked':
							await this.#waitWritable();
							break;
						case 'stopped':
							throw new Error('the peer stopped reading');
						case 'failed':
							throw new Error(write.error);
					}
				}
			},
			close: () => {
				this.update((s) => s.session.finish());
			},
			abort: (reason) => {
				this.update((s) =>
					s.session.reset(
						reason instanceof Error
							? reason.message
							: String(reason ?? 'aborted'),
					)
				);
			},
		});
		return { readable, writable };
	}

	setUsable(name: string, usable: boolean): void {
		const now = performance.now();
		this.update((s) => {
			for (const [id, carrier] of s.streams) {
				if (carrier.name === name) {
					s.session.carrierUsable(id, usable, now);
				}
			}
		});
	}

	carrierLost(id: CarrierId): void {
		const now = performance.now();
		this.update((s) => {
			const carrier = s.streams.get(id);
			if (carrier !== undefined) {
				s.streams.delete(id);
				carrier.stop();
				s.session.carrierDown(id, now);
			}
		});
	}

	attach(
		name: string,
		rank: number,
		usable: boolean,
		stream: PipeStream,
		reader = new ByteReader(stream.readable),
	): void {
		if (this.ended) {
			reader.cancel().catch(() => {});
			stream.writable.abort().catch(() => {});
			return;
		}
		const writer = stream.writable.getWriter();
		let kicked: (() => void) | null = null;
		const carrier: StreamCarrier = {
			name,
			queue: [],
			closed: false,
			kick: () => {
				const k = kicked;
				kicked = null;
				k?.();
			},
			stop: () => {
				if (carrier.closed) {
					return;
				}
				carrier.closed = true;
				carrier.kick();
				reader.cancel().catch(() => {});
				writer.abort().catch(() => {});
			},
		};
		const now = performance.now();
		const id = this.update((s) => {
			s.nextCarrier += 1;
			const id = s.nextCarrier;
			s.opening.delete(name);
			s.streams.set(id, carrier);
			s.session.carrierUp(id, rank, false);
			if (!usable) {
				s.session.carrierUsable(id, false, now);
			}
			return id;
		});
		(async () => {
			try {
				while (!carrier.closed) {
					const frame = carrier.queue.shift();
					if (frame === undefined) {
						await new Promise<void>((resolve) => kicked = resolve);
						continue;
					}
					await writer.write(frameBytes(frames.encode(frame)));
					this.wake();
				}
			} catch (e) {
				log.debug(`pipe carrier ${name} write ended`, e);
			}
			this.carrierLost(id);
		})();
		(async () => {
			try {
				while (!carrier.closed) {
					const bytes = await readFrame(reader);
					if (bytes === null) {
						break;
					}
					const frame = frames.decode(bytes);
					this.update((s) => s.session.handle(frame, performance.now()));
				}
			} catch (e) {
				if (!carrier.closed) {
					log.debug(`pipe carrier ${name} read ended`, e);
				}
			}
			this.carrierLost(id);
		})();
	}
}

export function spawn(shared: Shared, link: Link): () => void {
	const flow = link.key;
	let scheduled = false;
	let timer: ReturnType<typeof setTimeout> | null = null;
	let cancelBudget: (() => void) | null = null;
	let closedAt: number | null = null;

	const wake = () => {
		if (scheduled || shared.ended) {
			return;
		}
		scheduled = true;
		queueMicrotask(run);
	};

	const end = () => {
		if (shared.ended) {
			return;
		}
		shared.ended = true;
		if (timer !== null) {
			clearTimeout(timer);
		}
		cancelBudget?.();
		link.host.removeSession(link.key);
		if (!shared.session.isClosed()) {
			shared.session.reset('pipe session ended');
		}
		for (const carrier of shared.streams.values()) {
			carrier.stop();
		}
		shared.streams.clear();
		shared.dispatch();
	};

	const run = () => {
		scheduled = false;
		if (shared.ended) {
			return;
		}
		if (link.host.isClosed()) {
			end();
			return;
		}
		const now = performance.now();
		const outbox = link.host.outboxFor(link.peer);
		const opens = link.role === 'offerer'
			? link.host.carriersToOpen(link.peer, link.hint)
			: [];
		const toOpen: CarrierOpen[] = [];
		for (const open of opens) {
			const attached = [...shared.streams.values()].some((s) =>
				s.name === open.name
			);
			const failed = shared.openFailed.get(open.name);
			const backingOff = failed !== undefined && now < failed + OPEN_RETRY;
			if (!attached && !backingOff && !shared.opening.has(open.name)) {
				shared.opening.add(open.name);
				toOpen.push(open);
			}
		}
		const session = shared.session;
		const timeout = session.pollTimeout();
		if (timeout !== null && timeout <= now) {
			session.handleTimeout(now);
		}
		const writable = (c: CarrierId) => {
			if (c === INBAND) {
				return outbox?.bulkWritable(flow) ?? false;
			}
			const carrier = shared.streams.get(c);
			return carrier !== undefined && !carrier.closed &&
				carrier.queue.length < STREAM_QUEUE;
		};
		while (true) {
			const next = session.pollTransmit(now, writable);
			if (next === null) {
				break;
			}
			const [carrier, frame] = next;
			if (carrier === INBAND) {
				const message = link.host.pipeFrame(
					link.id,
					link.role === 'offerer',
					frame,
				);
				outbox!.route(
					message,
					{ kind: 'local', to: link.peer },
					frames.isBulk(frame) ? { kind: 'bulk', flow } : CONTROL,
				);
			} else {
				const stream = shared.streams.get(carrier);
				if (stream !== undefined) {
					stream.queue.push(frame);
					stream.kick();
				}
			}
		}
		shared.dispatch();
		const deadline = session.pollTimeout();
		const failed = session.failure() !== null;
		const closed = session.isClosed();
		for (const open of toOpen) {
			spawnOpen(shared, link, open);
		}
		if (failed) {
			end();
			return;
		}
		if (closed) {
			closedAt ??= now;
			if (now >= closedAt + LINGER) {
				end();
				return;
			}
		}
		const wakeAt = [deadline, closedAt === null ? null : closedAt + LINGER]
			.filter((t): t is number => t !== null);
		if (timer !== null) {
			clearTimeout(timer);
			timer = null;
		}
		if (wakeAt.length > 0) {
			timer = setTimeout(wake, Math.max(0, Math.min(...wakeAt) - now));
		}
		cancelBudget?.();
		cancelBudget = null;
		if (outbox !== null && !outbox.bulkWritable(flow)) {
			cancelBudget = outbox.onBudget(flow, wake);
		}
	};

	shared.setWake(wake);
	wake();
	return end;
}

function spawnOpen(shared: Shared, link: Link, open: CarrierOpen): void {
	(async () => {
		try {
			const stream = await open.open();
			const writer = stream.writable.getWriter();
			try {
				await writer.write(frameBytes(encodeHello(link.id)));
			} finally {
				writer.releaseLock();
			}
			shared.attach(
				open.name,
				open.rank,
				link.host.carrierUsable(open.name, link.peer),
				stream,
			);
		} catch (e) {
			log.debug(`pipe carrier ${open.name} could not open`, e);
			shared.update((s) => {
				s.opening.delete(open.name);
				s.openFailed.set(open.name, performance.now());
			});
		}
	})();
}

function encodeHello(id: ResourceId): Uint8Array {
	const output = new Output();
	PipeCarrierHello.serialize({ id, from_offerer: true }, output);
	return output.into_inner();
}

export async function readHello(
	reader: ByteReader,
): Promise<PipeCarrierHello.Ty> {
	const bytes = await readFrame(reader);
	if (bytes === null) {
		throw new Error('carrier closed before its hello');
	}
	const input = new Input(bytes);
	const hello = PipeCarrierHello.deserialize(input);
	if (input.remaining() !== 0) {
		throw new linkErrors.TrailingBytes.Error();
	}
	return hello;
}
