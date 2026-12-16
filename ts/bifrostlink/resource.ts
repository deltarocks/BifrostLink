import {
	type Input,
	type Output,
	PdsError,
} from '@deltarocks/pds-bytes-runtime';
import {
	readVarint,
	varintSize,
	writeVarint,
} from '@deltarocks/pds-bytes-runtime/protobuf';
import type { CapHandle, DynCapServer } from './cap.ts';
import type { PipeHost } from './pipe/host.ts';
import type { Pipe } from './pipe/mod.ts';

export type Cleanup = () => void;
export type ResourceId = bigint;
export type Parked = Array<[ResourceId, Cleanup]>;
export type Pump = (signal: AbortSignal) => Promise<void>;
export type PipePairFn = (hint: string) => [Pipe, Pipe];

export type CapEncodeHost = {
	readonly rpcId: number;
	readonly peerKey: string;
	exportCap(
		server: DynCapServer,
		raw: unknown,
	): { id: number; rollback: Cleanup };
	readonly localCaps?: CapHandle[];
};

export type CapDecodeHost = {
	adoptSenderHosted(id: number): CapHandle;
	resolveReceiverHosted(id: number): CapHandle;
	resolveIncomingPromise(rid: number, path: number[]): CapHandle;
	readonly localCaps?: CapHandle[];
};

let lastId = 0n;

export function nextResourceId(): ResourceId {
	return ++lastId;
}

type Encoding = {
	parked: Parked;
	pumps: Pump[];
	afterSend: Cleanup[];
	rollbacks: Cleanup[];
	destination: Uint8Array;
	pipePair: PipePairFn | null;
	capHost: CapEncodeHost | null;
};
type Decoding = {
	makeDrop: (id: ResourceId) => Cleanup;
	pipes: PipeHost;
	capHost: CapDecodeHost | null;
};

let encoding: Encoding | null = null;
let decoding: Decoding | null = null;

export function withEncode<R>(
	destination: Uint8Array,
	f: () => R,
	pipePair: PipePairFn | null = null,
	capHost: CapEncodeHost | null = null,
): { result: R; parked: Parked; pumps: Pump[]; afterSend: Cleanup[] } {
	const prev = encoding;
	const context: Encoding = {
		parked: [],
		pumps: [],
		afterSend: [],
		rollbacks: [],
		destination,
		pipePair,
		capHost,
	};
	encoding = context;
	try {
		const result = f();
		return {
			result,
			parked: context.parked,
			pumps: context.pumps,
			afterSend: context.afterSend,
		};
	} catch (e) {
		for (const [, cleanup] of context.parked) {
			cleanup();
		}
		for (const rollback of context.rollbacks) {
			rollback();
		}
		for (const done of context.afterSend) {
			done();
		}
		throw e;
	} finally {
		encoding = prev;
	}
}

export function withDecode<R>(
	makeDrop: (id: ResourceId) => Cleanup,
	pipes: PipeHost,
	f: () => R,
	capHost: CapDecodeHost | null = null,
): R {
	const prev = decoding;
	decoding = { makeDrop, pipes, capHost };
	try {
		return f();
	} finally {
		decoding = prev;
	}
}

export function encodeDestination(): Uint8Array | null {
	return encoding?.destination ?? null;
}

export function encodePipePair(hint: string): [Pipe, Pipe] | null {
	return encoding?.pipePair ? encoding.pipePair(hint) : null;
}

export function pushPump(pump: Pump): boolean {
	if (encoding === null) {
		return false;
	}
	encoding.pumps.push(pump);
	return true;
}

export function encodeCapHost(): CapEncodeHost | null {
	return encoding?.capHost ?? null;
}

export function pushAfterSend(fn: Cleanup): void {
	encoding?.afterSend.push(fn);
}

export function pushEncodeRollback(fn: Cleanup): void {
	encoding?.rollbacks.push(fn);
}

export function decodePipeHost(): PipeHost | null {
	return decoding?.pipes ?? null;
}

export function decodeCapHost(): CapDecodeHost | null {
	return decoding?.capHost ?? null;
}

const finalizer = new FinalizationRegistry<{ cleanup: Cleanup | null }>(
	(held) => {
		const cleanup = held.cleanup;
		held.cleanup = null;
		cleanup?.();
	},
);

export class Resource<T> {
	readonly value: T;
	#held: { cleanup: Cleanup | null };
	#id: ResourceId | null = null;

	constructor(value: T, cleanup: Cleanup) {
		this.value = value;
		this.#held = { cleanup };
		finalizer.register(this, this.#held, this);
	}

	get id(): ResourceId {
		return this.#id ??= nextResourceId();
	}

	#take(): Cleanup | null {
		const cleanup = this.#held.cleanup;
		this.#held.cleanup = null;
		finalizer.unregister(this);
		return cleanup;
	}

	leak(): T {
		this.#take();
		return this.value;
	}

	dispose(): T {
		this.#take()?.();
		return this.value;
	}

	[Symbol.dispose](): void {
		this.dispose();
	}

	static park<T>(resource: Resource<T>): Cleanup | null {
		return resource.#take();
	}
}

export function serialize<T>(resource: Resource<T>, output: Output): void {
	if (encoding === null) {
		throw new PdsError(
			'InvalidValue',
			'a resource can only be serialized inside a bifrostlink message',
		);
	}
	const id = resource.id;
	const cleanup = Resource.park(resource);
	if (cleanup === null) {
		throw new PdsError(
			'InvalidValue',
			'resource already serialized or dropped',
		);
	}
	encoding.parked.push([id, cleanup]);
	writeVarint(output, id);
}

export function id_size<T>(resource: Resource<T>): number {
	return varintSize(resource.id);
}

export function read_id(input: Input): ResourceId {
	return readVarint(input);
}

export function adopt<T>(id: ResourceId, payload: T): Resource<T> {
	if (decoding === null) {
		throw new PdsError(
			'InvalidValue',
			'a resource can only be deserialized inside a bifrostlink message',
		);
	}
	return new Resource(payload, decoding.makeDrop(id));
}
