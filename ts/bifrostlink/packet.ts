import { Input } from '@deltarocks/pds-bytes-runtime';
import * as Header from './generated/Header.ts';

export type Slots = { sender: number; receiver: number };

export function indexes(header: Header.Ty): [number, number] {
	return header.kind === 'request'
		? [header.value.sender.index, header.value.receiver.index]
		: [header.value.from.index, header.value.to.index];
}

export function slotsOf(header: Header.Ty): Slots {
	return header.kind === 'request'
		? { sender: header.value.sender.at, receiver: header.value.receiver.at }
		: { sender: header.value.from.at, receiver: header.value.to.at };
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
