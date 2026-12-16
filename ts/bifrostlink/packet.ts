import { Input } from '@deltarocks/pds-bytes-runtime';
import * as Header from './generated/Header.ts';

export type Slots = { sender: number; receiver: number };

export function indexes(header: Header.Ty): [number, number] {
	return header.body.kind === 'request'
		? [header.body.value.sender.index, header.body.value.receiver.index]
		: [header.body.value.from.index, header.body.value.to.index];
}

export function slotsOf(header: Header.Ty): Slots {
	return header.body.kind === 'request'
		? {
			sender: header.body.value.sender.at,
			receiver: header.body.value.receiver.at,
		}
		: { sender: header.body.value.from.at, receiver: header.body.value.to.at };
}

export function slots(message: Uint8Array): Slots | null {
	try {
		return slotsOf(Header.deserialize(new Input(message)));
	} catch {
		return null;
	}
}

export function stamp(
	message: Uint8Array,
	slots: Slots,
	sender: number,
	receiver: number,
): void {
	const view = new DataView(
		message.buffer,
		message.byteOffset,
		message.byteLength,
	);
	view.setUint16(slots.sender, sender);
	view.setUint16(slots.receiver, receiver);
}
