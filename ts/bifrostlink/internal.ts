import { Input, Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import * as add_forwarded from './generated/bifrostlink/Internal/add_forwarded/Request.ts';
import * as cancel_request from './generated/bifrostlink/Internal/cancel_request/Request.ts';
import * as datagram from './generated/bifrostlink/Internal/datagram/Request.ts';
import * as pipe_connected from './generated/bifrostlink/Internal/pipe_connected/Request.ts';
import * as pipe_failed from './generated/bifrostlink/Internal/pipe_failed/Request.ts';
import * as pipe_frame from './generated/bifrostlink/Internal/pipe_frame/Request.ts';
import * as remove_forwarded from './generated/bifrostlink/Internal/remove_forwarded/Request.ts';
import * as resource_dropped from './generated/bifrostlink/Internal/resource_dropped/Request.ts';
import {
	method,
	SERVICE_ID,
	SERVICE_NAME,
} from './generated/bifrostlink/Internal/service.ts';
import * as update_forwarded from './generated/bifrostlink/Internal/update_forwarded/Request.ts';
import * as Header from './generated/Header.ts';
import { keyOf } from './key.ts';
import { CONTROL, type Flow, type Lane } from './outbox.ts';
import * as frames from './pipe/frame.ts';
import type { Frame } from './pipe/session.ts';
import type { ResourceId } from './resource.ts';

export const ID = SERVICE_ID;
export const NAME = SERVICE_NAME;

export function decodeBody<T>(
	body: Uint8Array,
	deserialize: (input: Input) => T,
): T {
	const input = new Input(body);
	const value = deserialize(input);
	if (input.remaining() !== 0) {
		throw new PdsError('InvalidValue', 'trailing bytes');
	}
	return value;
}

function encode<T>(value: T, serialize: (v: T, o: Output) => void): Uint8Array {
	const output = new Output();
	serialize(value, output);
	return output.into_inner();
}

export function request(
	sender: Uint8Array,
	receiver: Uint8Array,
	service: number,
	method: bigint,
	rid: number | null,
	body: Uint8Array,
): Uint8Array {
	return encode<Header.Ty>({
		kind: 'request',
		value: {
			sender,
			receiver,
			service,
			method,
			rid: rid === null ? null : BigInt(rid),
			body,
		},
	}, Header.serialize);
}

export function response(
	rid: number,
	from: Uint8Array,
	to: Uint8Array,
	error: string | null,
	body: Uint8Array,
): Uint8Array {
	return encode<Header.Ty>({
		kind: 'response',
		value: { rid: BigInt(rid), from, to, error, body },
	}, Header.serialize);
}

function message<T>(
	me: Uint8Array,
	to: Uint8Array,
	m: bigint,
	value: T,
	serialize: (v: T, o: Output) => void,
): Uint8Array {
	return request(me, to, ID, m, null, encode(value, serialize));
}

export function addForwarded(
	me: Uint8Array,
	neighbor: Uint8Array,
	to: Uint8Array,
	rtt: number,
	path: Uint8Array[],
): Uint8Array {
	return message(me, neighbor, method.add_forwarded, {
		to,
		rtt: BigInt(rtt),
		path,
	}, add_forwarded.serialize);
}

export function updateForwarded(
	me: Uint8Array,
	neighbor: Uint8Array,
	to: Uint8Array,
	rtt: number,
	path: Uint8Array[],
): Uint8Array {
	return message(me, neighbor, method.update_forwarded, {
		to,
		rtt: BigInt(rtt),
		path,
	}, update_forwarded.serialize);
}

export function removeForwarded(
	me: Uint8Array,
	neighbor: Uint8Array,
	to: Uint8Array,
): Uint8Array {
	return message(
		me,
		neighbor,
		method.remove_forwarded,
		{ to },
		remove_forwarded.serialize,
	);
}

export function cancelRequest(
	me: Uint8Array,
	to: Uint8Array,
	rid: number,
): Uint8Array {
	return message(
		me,
		to,
		method.cancel_request,
		{ rid: BigInt(rid) },
		cancel_request.serialize,
	);
}

export function resourceDropped(
	me: Uint8Array,
	owner: Uint8Array,
	id: ResourceId,
): Uint8Array {
	return message(
		me,
		owner,
		method.resource_dropped,
		{ id },
		resource_dropped.serialize,
	);
}

export function pipeConnected(
	me: Uint8Array,
	owner: Uint8Array,
	id: ResourceId,
	provider: string,
): Uint8Array {
	return message(
		me,
		owner,
		method.pipe_connected,
		{ id, provider },
		pipe_connected.serialize,
	);
}

export function pipeFailed(
	me: Uint8Array,
	owner: Uint8Array,
	id: ResourceId,
	error: string,
): Uint8Array {
	return message(
		me,
		owner,
		method.pipe_failed,
		{ id, error },
		pipe_failed.serialize,
	);
}

export function pipeFrame(
	me: Uint8Array,
	peer: Uint8Array,
	id: ResourceId,
	fromOfferer: boolean,
	frame: Frame,
): Uint8Array {
	return message(me, peer, method.pipe_frame, {
		id,
		from_offerer: fromOfferer,
		frame: frames.toWire(frame),
	}, pipe_frame.serialize);
}

export function datagramMessage(
	me: Uint8Array,
	to: Uint8Array,
	channel: bigint,
	payload: Uint8Array,
): Uint8Array {
	return message(
		me,
		to,
		method.datagram,
		{ channel, payload },
		datagram.serialize,
	);
}

export function isDatagram(service: number, m: bigint): boolean {
	return service === ID && m === method.datagram;
}

export function datagramFlow(sender: Uint8Array, receiver: Uint8Array): Flow {
	return `d:${keyOf(sender)}:${keyOf(receiver)}`;
}

export function forwardLane(
	service: number,
	m: bigint,
	sender: Uint8Array,
	receiver: Uint8Array,
	body: Uint8Array,
): Lane {
	if (service !== ID || m !== method.pipe_frame) {
		return CONTROL;
	}
	try {
		const request = decodeBody(body, pipe_frame.deserialize);
		if (frames.isBulk(request.frame)) {
			return {
				kind: 'bulk',
				flow: `p:${request.id}:${request.from_offerer}:${keyOf(sender)}:${
					keyOf(receiver)
				}`,
			};
		}
	} catch {
		return CONTROL;
	}
	return CONTROL;
}

export type Incoming =
	| { kind: 'add_forwarded'; to: Uint8Array; rtt: number; path: Uint8Array[] }
	| {
		kind: 'update_forwarded';
		to: Uint8Array;
		rtt: number;
		path: Uint8Array[];
	}
	| { kind: 'remove_forwarded'; to: Uint8Array }
	| { kind: 'cancel_request'; rid: bigint }
	| { kind: 'resource_dropped'; id: ResourceId }
	| { kind: 'pipe_connected'; id: ResourceId; provider: string }
	| { kind: 'pipe_failed'; id: ResourceId; error: string }
	| { kind: 'pipe_frame'; id: ResourceId; fromOfferer: boolean; frame: Frame }
	| { kind: 'datagram'; channel: bigint; payload: Uint8Array };

const U32_MAX = 0xffffffff;

function rtt(value: bigint): number {
	return value > BigInt(U32_MAX) ? U32_MAX : Number(value);
}

export function decode(m: bigint, body: Uint8Array): Incoming {
	switch (m) {
		case method.add_forwarded: {
			const r = decodeBody(body, add_forwarded.deserialize);
			return { kind: 'add_forwarded', to: r.to, rtt: rtt(r.rtt), path: r.path };
		}
		case method.update_forwarded: {
			const r = decodeBody(body, update_forwarded.deserialize);
			return {
				kind: 'update_forwarded',
				to: r.to,
				rtt: rtt(r.rtt),
				path: r.path,
			};
		}
		case method.remove_forwarded:
			return {
				kind: 'remove_forwarded',
				to: decodeBody(body, remove_forwarded.deserialize).to,
			};
		case method.cancel_request:
			return {
				kind: 'cancel_request',
				rid: decodeBody(body, cancel_request.deserialize).rid,
			};
		case method.resource_dropped:
			return {
				kind: 'resource_dropped',
				id: decodeBody(body, resource_dropped.deserialize).id,
			};
		case method.pipe_connected: {
			const r = decodeBody(body, pipe_connected.deserialize);
			return { kind: 'pipe_connected', id: r.id, provider: r.provider };
		}
		case method.pipe_failed: {
			const r = decodeBody(body, pipe_failed.deserialize);
			return { kind: 'pipe_failed', id: r.id, error: r.error };
		}
		case method.pipe_frame: {
			const r = decodeBody(body, pipe_frame.deserialize);
			return {
				kind: 'pipe_frame',
				id: r.id,
				fromOfferer: r.from_offerer,
				frame: frames.fromWire(r.frame),
			};
		}
		case method.datagram: {
			const r = decodeBody(body, datagram.deserialize);
			return { kind: 'datagram', channel: r.channel, payload: r.payload };
		}
		default:
			throw new PdsError('InvalidValue', `unknown internal method ${m}`);
	}
}
