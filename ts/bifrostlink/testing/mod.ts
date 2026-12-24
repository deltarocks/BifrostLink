import { errors } from '@deltarocks/pds-bytes-runtime';
import type { Input, Output } from '@deltarocks/pds-bytes-runtime';
import {
	readVarint,
	writeVarint,
} from '@deltarocks/pds-bytes-runtime/protobuf';
import type { PipeStream } from '../pipe/host.ts';
import type { Pipe } from '../pipe/mod.ts';
import type { Resource } from '../resource.ts';
import { type AddressCodec, type Port, Rpc, type RpcOptions } from '../rpc.ts';
import { duplexPair } from '../stream.ts';
import * as test from './generated/test/mod.ts';

export { test };

export const codec: AddressCodec<number> = {
	encode(address: number, output: Output) {
		writeVarint(output, BigInt(address));
	},
	decode(input: Input): number {
		const value = readVarint(input);
		if (value > 0xffffffffn) {
			throw new errors.IntegerOverflow.Error();
		}
		return Number(value);
	},
};

export function node(
	me: number,
	options: Omit<RpcOptions<number>, 'codec'> = {},
): Rpc<number> {
	return new Rpc(me, { codec, ...options });
}

export function direct(rpc: Rpc<number>, peer: number, port: Port) {
	return { me: rpc.me, peer, proof: {}, port };
}

export function attach(
	rpc: Rpc<number>,
	peer: number,
	port: Port,
	rtt = 0,
): void {
	rpc.addLink(direct(rpc, peer, port), rtt);
}

export function link(a: Rpc<number>, b: Rpc<number>, rtt = 0): void {
	const [pa, pb] = duplexPair();
	attach(a, b.me, pa, rtt);
	attach(b, a.me, pb, rtt);
}

export function unlink(a: Rpc<number>, b: Rpc<number>): void {
	a.removeDirect(b.me);
	b.removeDirect(a.me);
}

export function sleep(ms: number): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function within<T>(promise: Promise<T>, ms = 5000): Promise<T> {
	let timer: ReturnType<typeof setTimeout> | undefined;
	try {
		return await Promise.race([
			promise,
			new Promise<never>((_, reject) => {
				timer = setTimeout(
					() => reject(new Error(`timed out after ${ms}ms`)),
					ms,
				);
			}),
		]);
	} finally {
		clearTimeout(timer);
	}
}

export class Pinger implements test.Pinger.Server<number> {
	observed: bigint[] = [];
	cancelled = 0;
	constructor(readonly delay = 0) {}

	async ping(
		_from: number,
		{ value }: { value: bigint },
		signal: AbortSignal,
	): Promise<bigint> {
		if (this.delay > 0) {
			await new Promise<void>((resolve) => {
				const timer = setTimeout(resolve, this.delay);
				signal.addEventListener('abort', () => {
					clearTimeout(timer);
					this.cancelled++;
					resolve();
				}, { once: true });
			});
		}
		return value + 1n;
	}

	seen(_from: number, { value }: { value: bigint }): void {
		this.observed.push(value);
	}
}

export function pattern(len: number): Uint8Array {
	const out = new Uint8Array(len);
	for (let i = 0; i < len; i++) {
		out[i] = (i * 131 + Math.floor(i / 7)) & 0xff;
	}
	return out;
}

export async function readAll(
	readable: ReadableStream<Uint8Array>,
): Promise<Uint8Array> {
	const chunks: Uint8Array[] = [];
	let total = 0;
	for await (const chunk of readable) {
		chunks.push(chunk);
		total += chunk.length;
	}
	const out = new Uint8Array(total);
	let offset = 0;
	for (const chunk of chunks) {
		out.set(chunk, offset);
		offset += chunk.length;
	}
	return out;
}

export async function writeAll(
	writable: WritableStream<Uint8Array>,
	data: Uint8Array,
	chunk = 32 << 10,
): Promise<void> {
	const writer = writable.getWriter();
	for (let i = 0; i < data.length; i += chunk) {
		await writer.write(data.subarray(i, i + chunk));
	}
	await writer.close();
}

export function echo(stream: PipeStream): void {
	stream.readable.pipeTo(stream.writable).catch(() => {});
}

export class Piper implements test.Piper.Server<number> {
	held: Pipe[] = [];
	constructor(readonly rpc: Rpc<number>) {}

	async echo(_from: number, { io }: { io: Pipe }): Promise<bigint> {
		echo(await io.connect());
		return 1n;
	}

	ignore(_from: number, { io }: { io: Pipe }): bigint {
		io.dispose();
		return 0n;
	}

	hold(_from: number, { io }: { io: Pipe }): bigint {
		this.held.push(io);
		return 0n;
	}

	async spawn(
		_from: number,
		{ stdin }: test.Piper.spawn.Request.Ty,
	): Promise<bigint> {
		if (stdin.kind === 'null') {
			return 0n;
		}
		echo(await stdin.value.connect());
		return 1n;
	}

	async offer(from: number): Promise<Pipe> {
		const [pipe, accept] = await this.rpc.remote(from).pipe('offer');
		accept.accept().then(echo, () => {});
		return pipe;
	}

	async drain(_from: number, { io }: { io: Pipe }): Promise<bigint> {
		const stream = await io.connect();
		stream.writable.close().catch(() => {});
		return BigInt((await readAll(stream.readable)).length);
	}

	async send(
		_from: number,
		{ io, len }: { io: Pipe; len: bigint },
	): Promise<bigint> {
		const stream = await io.connect();
		stream.readable.cancel().catch(() => {});
		writeAll(stream.writable, pattern(Number(len))).catch(() => {});
		return len;
	}
}

export class Giver implements test.Giver.Server<number> {
	constructor(readonly onGive: (res: Resource<bigint>) => void) {}

	give(_from: number, { res }: { res: Resource<bigint> }): void {
		this.onGive(res);
	}

	give_many(_from: number, { res }: { res: Resource<bigint>[] }): void {
		for (const r of res) {
			this.onGive(r);
		}
	}
}
