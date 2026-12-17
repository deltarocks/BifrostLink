import { Input, Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import {
	readVarint,
	varintSize,
	writeVarint,
} from '@deltarocks/pds-bytes-runtime/protobuf';
import type { CapHandle, DynCapServer, RawCapControl } from './cap.ts';
import type { Ty as CapId } from './generated/CapId.ts';
import type { PipeHost } from './pipe/host.ts';
import type { Pipe } from './pipe/mod.ts';
import type { Ty as ResourceId } from './generated/ResourceId.ts';

export type Cleanup = () => void;
export type { ResourceId };
export type Parked = Array<[ResourceId, Cleanup]>;
export type Pump = (signal: AbortSignal) => Promise<void>;
export type PipePairFn = (hint: string) => [Pipe, Pipe];

export type CapEncodeHost = {
	readonly rpcId: number;
	readonly peerKey: string;
	exportCap(
		server: DynCapServer,
		raw: unknown,
		control?: RawCapControl | null,
		ownerCap?: CapId | null,
	): {
		id: CapId;
		resumable?: { interfaceId: number; resumeId: Uint8Array };
		rollback: Cleanup;
	};
	registerPipeOwnerCap?(id: ResourceId, ownerCap: CapId): void;
	readonly localCaps?: CapHandle[];
};

export type CapDecodeHost = {
	adoptSenderHosted(id: CapId): CapHandle;
	adoptResumable(
		id: CapId,
		interfaceId: number,
		resumeId: Uint8Array,
	): CapHandle;
	resolveReceiverHosted(id: CapId): CapHandle;
	resolveIncomingPromise(rid: number, path: number[]): CapHandle;
	readonly localCaps?: CapHandle[];
};

const EMPTY = new Uint8Array(0);

export class ResourceIds {
	#last = 0n;

	next(): ResourceId {
		return ++this.#last as ResourceId;
	}
}

export class EncodeOutput extends Output {
	readonly parked: Parked = [];
	readonly pumps: Pump[] = [];
	readonly afterSend: Cleanup[] = [];
	readonly rollbacks: Cleanup[] = [];
	readonly destination: Uint8Array | null;
	readonly pipePair: PipePairFn | null;
	readonly capHost: CapEncodeHost | null;
	readonly ownerCap: CapId | null;
	#resourceIds: ResourceIds | null;

	constructor(
		destination: Uint8Array | null,
		pipePair: PipePairFn | null,
		capHost: CapEncodeHost | null,
		resourceIds: ResourceIds | null,
		ownerCap: CapId | null = null,
	) {
		super();
		this.destination = destination;
		this.pipePair = pipePair;
		this.capHost = capHost;
		this.#resourceIds = resourceIds;
		this.ownerCap = ownerCap;
	}

	static peer(
		destination: Uint8Array,
		pipePair: PipePairFn,
		capHost: CapEncodeHost,
		resourceIds: ResourceIds,
		ownerCap: CapId | null = null,
	): EncodeOutput {
		return new EncodeOutput(
			destination,
			pipePair,
			capHost,
			resourceIds,
			ownerCap,
		);
	}

	static local(capHost: CapEncodeHost): EncodeOutput {
		return new EncodeOutput(EMPTY, null, capHost, null, null);
	}

	static detached(): EncodeOutput {
		return new EncodeOutput(null, null, null, null, null);
	}

	get resourceIds(): ResourceIds {
		return this.#resourceIds ??= new ResourceIds();
	}

	encode(serialize: (output: EncodeOutput) => void): Uint8Array {
		try {
			serialize(this);
			return this.into_inner();
		} catch (e) {
			for (const [, cleanup] of this.parked) {
				cleanup();
			}
			for (const rollback of this.rollbacks) {
				rollback();
			}
			for (const done of this.afterSend) {
				done();
			}
			throw e;
		}
	}

	subEncode(serialize: (output: EncodeOutput) => void): Uint8Array {
		const sub = new EncodeOutput(
			this.destination,
			this.pipePair,
			this.capHost,
			this.#resourceIds,
			this.ownerCap,
		);
		try {
			serialize(sub);
			this.parked.push(...sub.parked);
			this.pumps.push(...sub.pumps);
			this.afterSend.push(...sub.afterSend);
			this.rollbacks.push(...sub.rollbacks);
			return sub.into_inner();
		} catch (e) {
			for (const [, cleanup] of sub.parked) {
				cleanup();
			}
			for (const rollback of sub.rollbacks) {
				rollback();
			}
			for (const done of sub.afterSend) {
				done();
			}
			throw e;
		}
	}
}

export class DecodeInput extends Input {
	readonly makeDrop: (id: ResourceId) => Cleanup;
	readonly pipes: PipeHost;
	readonly capHost: CapDecodeHost;

	constructor(
		data: Uint8Array,
		makeDrop: (id: ResourceId) => Cleanup,
		pipes: PipeHost,
		capHost: CapDecodeHost,
	) {
		super(data);
		this.makeDrop = makeDrop;
		this.pipes = pipes;
		this.capHost = capHost;
	}

	protected override sub(data: Uint8Array): this {
		return new DecodeInput(
			data,
			this.makeDrop,
			this.pipes,
			this.capHost,
		) as this;
	}

	decode<T>(deserialize: (input: DecodeInput) => T): T {
		const value = deserialize(this);
		if (this.remaining() !== 0) {
			throw new PdsError('InvalidValue', 'trailing bytes');
		}
		return value;
	}

	subDecode<T>(data: Uint8Array, deserialize: (input: DecodeInput) => T): T {
		return new DecodeInput(
			data,
			this.makeDrop,
			this.pipes,
			this.capHost,
		).decode(deserialize);
	}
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
	#ids: ResourceIds | null = null;

	constructor(value: T, cleanup: Cleanup) {
		this.value = value;
		this.#held = { cleanup };
		finalizer.register(this, this.#held, this);
	}

	idIn(ids: ResourceIds): ResourceId {
		if (this.#id === null || this.#ids !== ids) {
			this.#ids = ids;
			this.#id = ids.next();
		}
		return this.#id;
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

export function serialize<T>(
	resource: Resource<T>,
	output: EncodeOutput,
): void {
	if (output.destination === null) {
		throw new PdsError(
			'InvalidValue',
			'a resource can only be serialized inside a bifrostlink message',
		);
	}
	const id = resource.idIn(output.resourceIds);
	const cleanup = Resource.park(resource);
	if (cleanup === null) {
		throw new PdsError(
			'InvalidValue',
			'resource already serialized or dropped',
		);
	}
	output.parked.push([id, cleanup]);
	writeVarint(output, id);
}

export function id_size<T>(
	resource: Resource<T>,
	context: EncodeOutput,
): number {
	return varintSize(resource.idIn(context.resourceIds));
}

export function read_id(input: Input): ResourceId {
	return readVarint(input) as ResourceId;
}

export function adopt<T>(
	input: DecodeInput,
	id: ResourceId,
	payload: T,
): Resource<T> {
	return new Resource(payload, input.makeDrop(id));
}
