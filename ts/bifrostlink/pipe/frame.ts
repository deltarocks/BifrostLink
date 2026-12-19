import * as linkErrors from '../errors/mod.ts';
import { Input, Output } from '@deltarocks/pds-bytes-runtime';
import * as PipeFrame from '../generated/PipeFrame.ts';
import type { Frame } from './session.ts';

export function isBulk(frame: { kind: string }): boolean {
	return frame.kind === 'data' || frame.kind === 'probe' ||
		frame.kind === 'blocked';
}

export function encode(frame: Frame): Uint8Array {
	const output = new Output();
	PipeFrame.serialize(frame, output);
	return output.into_inner();
}

export function decode(bytes: Uint8Array): Frame {
	const input = new Input(bytes);
	const frame = PipeFrame.deserialize(input);
	if (input.remaining() !== 0) {
		throw new linkErrors.TrailingBytes.Error();
	}
	return frame;
}
