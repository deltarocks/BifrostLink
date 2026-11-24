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
import type { PipeHost } from './pipe/host.ts';

export type Cleanup = () => void;
export type ResourceId = bigint;
export type Parked = Array<[ResourceId, Cleanup]>;

let lastId = 0n;

export function nextResourceId(): ResourceId {
	return ++lastId;
}

type Encoding = { parked: Parked; destination: Uint8Array };
type Decoding = { makeDrop: (id: ResourceId) => Cleanup; pipes: PipeHost };

let encoding: Encoding | null = null;
let decoding: Decoding | null = null;

export function withEncode<R>(
	destination: Uint8Array,
	f: () => R,
): { result: R; parked: Parked } {
	const prev = encoding;
	const context: Encoding = { parked: [], destination };
	encoding = context;
	try {
		const result = f();
		return { result, parked: context.parked };
	} catch (e) {
		for (const [, cleanup] of context.parked) {
			cleanup();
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
): R {
	const prev = decoding;
	decoding = { makeDrop, pipes };
	try {
		return f();
	} finally {
		decoding = prev;
	}
}

export function encodeDestination(): Uint8Array | null {
	return encoding?.destination ?? null;
}

export function decodePipeHost(): PipeHost | null {
	return decoding?.pipes ?? null;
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
