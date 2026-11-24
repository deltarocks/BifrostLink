import { Input, Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import * as PipeFrame from '../generated/PipeFrame.ts';
import type { Frame } from './session.ts';

export function toWire(frame: Frame): PipeFrame.Ty {
	switch (frame.kind) {
		case 'data':
			return {
				kind: 'data',
				value: {
					offset: BigInt(frame.offset),
					fin: frame.fin,
					data: frame.data,
				},
			};
		case 'probe':
			return { kind: 'probe', value: BigInt(frame.offset) };
		case 'ack':
			return {
				kind: 'ack',
				value: {
					offset: BigInt(frame.offset),
					limit: BigInt(frame.limit),
					fin: frame.fin,
					probe: frame.probe === null ? null : BigInt(frame.probe),
					delay: BigInt(frame.delay),
				},
			};
		case 'stop':
			return { kind: 'stop' };
		case 'reset':
			return { kind: 'reset', value: frame.error };
		case 'blocked':
			return { kind: 'blocked', value: BigInt(frame.limit) };
	}
}

export function fromWire(frame: PipeFrame.Ty): Frame {
	switch (frame.kind) {
		case 'data':
			return {
				kind: 'data',
				offset: Number(frame.value.offset),
				fin: frame.value.fin,
				data: frame.value.data,
			};
		case 'probe':
			return { kind: 'probe', offset: Number(frame.value) };
		case 'ack':
			return {
				kind: 'ack',
				offset: Number(frame.value.offset),
				limit: Number(frame.value.limit),
				fin: frame.value.fin,
				probe: frame.value.probe === null ? null : Number(frame.value.probe),
				delay: Number(frame.value.delay),
			};
		case 'stop':
			return { kind: 'stop' };
		case 'reset':
			return { kind: 'reset', error: frame.value };
		case 'blocked':
			return { kind: 'blocked', limit: Number(frame.value) };
	}
}

export function isBulk(frame: { kind: string }): boolean {
	return frame.kind === 'data' || frame.kind === 'probe' ||
		frame.kind === 'blocked';
}

export function encode(frame: Frame): Uint8Array {
	const output = new Output();
	PipeFrame.serialize(toWire(frame), output);
	return output.into_inner();
}

export function decode(bytes: Uint8Array): Frame {
	const input = new Input(bytes);
	const frame = PipeFrame.deserialize(input);
	if (input.remaining() !== 0) {
		throw new PdsError('InvalidValue', 'trailing bytes after a pipe frame');
	}
	return fromWire(frame);
}
