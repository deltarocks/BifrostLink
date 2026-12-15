import {
	type Input,
	Output,
	PdsError,
} from '@deltarocks/pds-bytes-runtime';
import { writeVarint } from '@deltarocks/pds-bytes-runtime/protobuf';
import { StreamError } from './error.ts';
import { decodeBody } from './internal.ts';
import * as pipes from './pipe/mod.ts';
import { encodePipePair, pushPump } from './resource.ts';
import { AsyncQueue, ByteReader } from './stream.ts';

const TAG_ITEM = 0x00;
const TAG_END = 0x01;
const TAG_ABORT = 0x02;

const MAX_ITEM_BYTES = 64 * 1024 * 1024;
const MAX_ABORT_BYTES = 64 * 1024;
const PIPE_HINT = 'bifrostlink:iterator';

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export type InputStream<T> = AsyncIterable<T>;

type ChannelEntry<T> = { kind: 'item'; value: T } | {
	kind: 'abort';
	reason: string;
};

export class Channel<T> implements AsyncIterable<T> {
	#queue = new AsyncQueue<ChannelEntry<T>>();
	#closed = false;

	push(value: T): void {
		if (this.#closed) {
			throw new StreamError('aborted', 'channel is closed');
		}
		this.#queue.push({ kind: 'item', value });
	}

	close(): void {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.#queue.close();
	}

	abort(reason: string): void {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.#queue.push({ kind: 'abort', reason });
		this.#queue.close();
	}

	async *[Symbol.asyncIterator](): AsyncIterator<T> {
		while (true) {
			const entry = await this.#queue.next();
			if (entry === null) {
				return;
			}
			if (entry.kind === 'abort') {
				throw new StreamError('aborted', entry.reason);
			}
			yield entry.value;
		}
	}
}

function buildFrame(tag: number, payload: Uint8Array): Uint8Array {
	const header = new Output();
	header.write(new Uint8Array([tag]));
	writeVarint(header, BigInt(payload.length));
	const head = header.into_inner();
	const out = new Uint8Array(head.length + payload.length);
	out.set(head, 0);
	out.set(payload, head.length);
	return out;
}

async function readVarintAsync(reader: ByteReader): Promise<number> {
	let out = 0n;
	for (let i = 0; i < 10; i++) {
		const byte = await reader.byte();
		if (byte === null) {
			throw new StreamError('truncated', 'stream truncated inside varint');
		}
		out |= BigInt(byte & 0x7f) << BigInt(7 * i);
		if ((byte & 0x80) === 0) {
			if (out > BigInt(Number.MAX_SAFE_INTEGER)) {
				throw new StreamError('protocol', 'varint exceeds safe integer');
			}
			return Number(out);
		}
	}
	throw new StreamError('protocol', 'varint overflow in stream frame');
}

async function readExactOrTruncated(
	reader: ByteReader,
	len: number,
	what: string,
): Promise<Uint8Array> {
	if (len === 0) {
		return new Uint8Array(0);
	}
	try {
		return await reader.exact(len);
	} catch (e) {
		if (e instanceof Error && e.message === 'unexpected end of stream') {
			throw new StreamError('truncated', `stream truncated in ${what}`);
		}
		throw new StreamError(
			'io',
			e instanceof Error ? e.message : String(e),
			e,
		);
	}
}

async function pumpInputStream<T>(
	local: pipes.Pipe,
	source: InputStream<T>,
	encode: (value: T, output: Output) => void,
	signal: AbortSignal,
): Promise<void> {
	let stream;
	try {
		stream = await local.connect(signal);
	} catch {
		return;
	}
	const writer = stream.writable.getWriter();
	stream.readable.cancel().catch(() => {});
	const onAbort = () => {
		writer.abort().catch(() => {});
	};
	signal.addEventListener('abort', onAbort, { once: true });
	try {
		for await (const item of source) {
			if (signal.aborted) {
				return;
			}
			const out = new Output();
			encode(item, out);
			await writer.write(buildFrame(TAG_ITEM, out.into_inner()));
		}
		if (!signal.aborted) {
			await writer.write(new Uint8Array([TAG_END]));
			await writer.close();
		}
	} catch (e) {
		if (!signal.aborted) {
			const msg = e instanceof Error ? e.message : String(e);
			const encoded = textEncoder.encode(msg).subarray(0, MAX_ABORT_BYTES);
			try {
				await writer.write(buildFrame(TAG_ABORT, encoded));
				await writer.close();
			} catch {
				// peer already closed
			}
		}
	} finally {
		signal.removeEventListener('abort', onAbort);
		writer.releaseLock();
	}
}

export function serialize<T>(
	stream: InputStream<T>,
	output: Output,
	encode: (value: T, output: Output) => void,
): void {
	const pair = encodePipePair(PIPE_HINT);
	if (pair === null) {
		throw new PdsError(
			'InvalidValue',
			'an InputStream can only be serialized inside a bifrostlink request',
		);
	}
	const [local, remote] = pair;
	pipes.serialize(remote, output);
	if (!pushPump((signal) => pumpInputStream(local, stream, encode, signal))) {
		throw new PdsError(
			'InvalidValue',
			'InputStream serialized outside encode context',
		);
	}
}

export function deserialize<T>(
	input: Input,
	decode: (input: Input) => T,
): InputStream<T> {
	const pipe = pipes.deserialize(input);
	let started = false;
	return {
		[Symbol.asyncIterator](): AsyncIterator<T> {
			if (started) {
				throw new StreamError('protocol', 'InputStream can only be iterated once');
			}
			started = true;
			let reader: ByteReader | null = null;
			let stream: Awaited<ReturnType<pipes.Pipe['connect']>> | null = null;
			let done = false;

			const cleanup = async () => {
				done = true;
				if (reader !== null) {
					await reader.cancel().catch(() => {});
					reader = null;
				}
				if (stream !== null) {
					await stream.writable.close().catch(() => {});
					stream = null;
				}
			};

			return {
				async next(): Promise<IteratorResult<T, void>> {
					if (done) {
						return { value: undefined, done: true };
					}
					if (reader === null) {
						try {
							stream = await pipe.connect();
							stream.writable.close().catch(() => {});
							reader = new ByteReader(stream.readable);
						} catch (e) {
							done = true;
							throw new StreamError(
								'io',
								e instanceof Error ? e.message : String(e),
								e,
							);
						}
					}
					let tag: number | null;
					try {
						tag = await reader.byte();
					} catch (e) {
						await cleanup();
						throw new StreamError(
							'io',
							e instanceof Error ? e.message : String(e),
							e,
						);
					}
					if (tag === null) {
						await cleanup();
						throw new StreamError(
							'truncated',
							'stream truncated before end-of-stream',
						);
					}
					if (tag === TAG_END) {
						await cleanup();
						return { value: undefined, done: true };
					}
					if (tag === TAG_ABORT) {
						try {
							const len = await readVarintAsync(reader);
							if (len > MAX_ABORT_BYTES) {
								throw new StreamError('protocol', 'abort reason exceeds limit');
							}
							const reasonBytes = await readExactOrTruncated(
								reader,
								len,
								'abort reason',
							);
							const reason = textDecoder.decode(reasonBytes);
							throw new StreamError('aborted', reason);
						} finally {
							await cleanup();
						}
					}
					if (tag === TAG_ITEM) {
						try {
							const len = await readVarintAsync(reader);
							if (len > MAX_ITEM_BYTES) {
								throw new StreamError(
									'protocol',
									`stream item length ${len} exceeds maximum ${MAX_ITEM_BYTES}`,
								);
							}
							const payload = await readExactOrTruncated(
								reader,
								len,
								'item payload',
							);
							let item: T;
							try {
								item = decodeBody(payload, decode);
							} catch (e) {
								throw new StreamError(
									'decode',
									e instanceof Error ? e.message : String(e),
									e,
								);
							}
							return { value: item, done: false };
						} catch (e) {
							await cleanup();
							throw e;
						}
					}
					await cleanup();
					throw new StreamError(
						'protocol',
						`unknown stream frame tag 0x${tag.toString(16).padStart(2, '0')}`,
					);
				},
				async return(): Promise<IteratorResult<T, void>> {
					await cleanup();
					return { value: undefined, done: true };
				},
			};
		},
	};
}

export function size_of<T>(_stream: InputStream<T>): number {
	return 0;
}
