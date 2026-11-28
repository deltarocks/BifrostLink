import { Input, Output, PdsError } from '@deltarocks/pds-bytes-runtime';
import * as add_forwarded from './generated/bifrostlink/Internal/add_forwarded/Request.ts';
import * as cancel_request from './generated/bifrostlink/Internal/cancel_request/Request.ts';
import * as datagram from './generated/bifrostlink/Internal/datagram/Request.ts';
import * as pipe_connected from './generated/bifrostlink/Internal/pipe_connected/Request.ts';
import * as pipe_failed from './generated/bifrostlink/Internal/pipe_failed/Request.ts';
import * as pipe_frame from './generated/bifrostlink/Internal/pipe_frame/Request.ts';
import * as pipe_join from './generated/bifrostlink/Internal/pipe_join/Request.ts';
import * as pipe_join_failed from './generated/bifrostlink/Internal/pipe_join_failed/Request.ts';
import * as pipe_joined from './generated/bifrostlink/Internal/pipe_joined/Request.ts';
import * as pipe_leave from './generated/bifrostlink/Internal/pipe_leave/Request.ts';
import * as pipe_offer from './generated/bifrostlink/Internal/pipe_offer/Request.ts';
import * as pipe_release from './generated/bifrostlink/Internal/pipe_release/Request.ts';
import * as remove_forwarded from './generated/bifrostlink/Internal/remove_forwarded/Request.ts';
import * as resource_dropped from './generated/bifrostlink/Internal/resource_dropped/Request.ts';
import {
	method,
	SERVICE_ID,
	SERVICE_NAME,
} from './generated/bifrostlink/Internal/service.ts';
import * as update_forwarded from './generated/bifrostlink/Internal/update_forwarded/Request.ts';
import * as Header from './generated/Header.ts';
import type { Key } from './key.ts';
import { CONTROL, type Flow, type Lane } from './outbox.ts';
import * as frames from './pipe/frame.ts';
import { checkToken, type Message } from './pipe/rendezvous.ts';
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

const UNSTAMPED = { index: 0, at: 0 };

export function request(
	service: number,
	method: bigint,
	rid: number | null,
	body: Uint8Array,
): Uint8Array {
	return encode<Header.Ty>({
		kind: 'request',
		value: {
			sender: UNSTAMPED,
			receiver: UNSTAMPED,
			service,
			method,
			rid: rid === null ? null : BigInt(rid),
			body,
		},
	}, Header.serialize);
}

export function response(
	rid: number,
	error: string | null,
	body: Uint8Array,
): Uint8Array {
	return encode<Header.Ty>({
		kind: 'response',
		value: {
			rid: BigInt(rid),
			from: UNSTAMPED,
			to: UNSTAMPED,
			error,
			body,
		},
	}, Header.serialize);
}

function message<T>(
	m: bigint,
	value: T,
	serialize: (v: T, o: Output) => void,
): Uint8Array {
	return request(ID, m, null, encode(value, serialize));
}

export function addForwarded(
	index: number,
	to: Uint8Array,
	rtt: number,
	path: Uint8Array[],
): Uint8Array {
	return message(method.add_forwarded, {
		index,
		to,
		rtt: BigInt(rtt),
		path,
	}, add_forwarded.serialize);
}

export function updateForwarded(
	index: number,
	rtt: number,
	path: Uint8Array[],
): Uint8Array {
	return message(method.update_forwarded, {
		index,
		rtt: BigInt(rtt),
		path,
	}, update_forwarded.serialize);
}

export function removeForwarded(index: number, rid: number): Uint8Array {
	return request(
		ID,
		method.remove_forwarded,
		rid,
		encode({ index }, remove_forwarded.serialize),
	);
}

export function cancelRequest(
	rid: number,
): Uint8Array {
	return message(
		method.cancel_request,
		{ rid: BigInt(rid) },
		cancel_request.serialize,
	);
}

export function resourceDropped(
	id: ResourceId,
): Uint8Array {
	return message(
		method.resource_dropped,
		{ id },
		resource_dropped.serialize,
	);
}

export function pipeConnected(
	id: ResourceId,
	provider: string,
): Uint8Array {
	return message(
		method.pipe_connected,
		{ id, provider },
		pipe_connected.serialize,
	);
}

export function pipeFailed(
	id: ResourceId,
	error: string,
): Uint8Array {
	return message(
		method.pipe_failed,
		{ id, error },
		pipe_failed.serialize,
	);
}

export function pipeFrame(
	id: ResourceId,
	fromOfferer: boolean,
	frame: Frame,
): Uint8Array {
	return message(method.pipe_frame, {
		id,
		from_offerer: fromOfferer,
		frame: frames.toWire(frame),
	}, pipe_frame.serialize);
}

export function datagramMessage(
	channel: bigint,
	payload: Uint8Array,
): Uint8Array {
	return message(
		method.datagram,
		{ channel, payload },
		datagram.serialize,
	);
}

export function rendezvous(value: Message): Uint8Array {
	switch (value.kind) {
		case 'join':
			return message(method.pipe_join, {
				token: value.token,
				offerer: value.offerer,
			}, pipe_join.serialize);
		case 'joined':
			return message(method.pipe_joined, {
				token: value.token,
				offerer: value.offerer,
				peer: value.peer,
				handle: value.handle,
			}, pipe_joined.serialize);
		case 'join_failed':
			return message(method.pipe_join_failed, {
				token: value.token,
				offerer: value.offerer,
				error: value.error,
			}, pipe_join_failed.serialize);
		case 'offer':
			return message(method.pipe_offer, {
				token: value.token,
				handle: value.handle,
			}, pipe_offer.serialize);
		case 'leave':
			return message(method.pipe_leave, {
				token: value.token,
				offerer: value.offerer,
			}, pipe_leave.serialize);
		case 'release':
			return message(
				method.pipe_release,
				{ id: value.id },
				pipe_release.serialize,
			);
	}
}

export function isDatagram(service: number, m: bigint): boolean {
	return service === ID && m === method.datagram;
}

export function isRoute(m: bigint): boolean {
	return m === method.add_forwarded || m === method.update_forwarded ||
		m === method.remove_forwarded;
}

export function datagramFlow(sender: Key, receiver: Key): Flow {
	return `d:${sender}:${receiver}`;
}

export function forwardLane(
	service: number,
	m: bigint,
	sender: Key,
	receiver: Key,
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
				flow: `p:${request.id}:${request.from_offerer}:${sender}:${receiver}`,
			};
		}
	} catch {
		return CONTROL;
	}
	return CONTROL;
}

export type Incoming =
	| {
		kind: 'add_forwarded';
		index: number;
		to: Uint8Array;
		rtt: number;
		path: Uint8Array[];
	}
	| {
		kind: 'update_forwarded';
		index: number;
		rtt: number;
		path: Uint8Array[];
	}
	| { kind: 'remove_forwarded'; index: number }
	| { kind: 'cancel_request'; rid: bigint }
	| { kind: 'resource_dropped'; id: ResourceId }
	| { kind: 'pipe_connected'; id: ResourceId; provider: string }
	| { kind: 'pipe_failed'; id: ResourceId; error: string }
	| { kind: 'pipe_frame'; id: ResourceId; fromOfferer: boolean; frame: Frame }
	| { kind: 'datagram'; channel: bigint; payload: Uint8Array }
	| { kind: 'rendezvous'; message: Message };

const U32_MAX = 0xffffffff;

function rtt(value: bigint): number {
	return value > BigInt(U32_MAX) ? U32_MAX : Number(value);
}

export function decode(m: bigint, body: Uint8Array): Incoming {
	switch (m) {
		case method.add_forwarded: {
			const r = decodeBody(body, add_forwarded.deserialize);
			return {
				kind: 'add_forwarded',
				index: r.index,
				to: r.to,
				rtt: rtt(r.rtt),
				path: r.path,
			};
		}
		case method.update_forwarded: {
			const r = decodeBody(body, update_forwarded.deserialize);
			return {
				kind: 'update_forwarded',
				index: r.index,
				rtt: rtt(r.rtt),
				path: r.path,
			};
		}
		case method.remove_forwarded:
			return {
				kind: 'remove_forwarded',
				index: decodeBody(body, remove_forwarded.deserialize).index,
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
		case method.pipe_join: {
			const r = decodeBody(body, pipe_join.deserialize);
			return {
				kind: 'rendezvous',
				message: {
					kind: 'join',
					token: checkToken(r.token),
					offerer: r.offerer,
				},
			};
		}
		case method.pipe_joined: {
			const r = decodeBody(body, pipe_joined.deserialize);
			return {
				kind: 'rendezvous',
				message: {
					kind: 'joined',
					token: checkToken(r.token),
					offerer: r.offerer,
					peer: r.peer,
					handle: r.handle,
				},
			};
		}
		case method.pipe_join_failed: {
			const r = decodeBody(body, pipe_join_failed.deserialize);
			return {
				kind: 'rendezvous',
				message: {
					kind: 'join_failed',
					token: checkToken(r.token),
					offerer: r.offerer,
					error: r.error,
				},
			};
		}
		case method.pipe_offer: {
			const r = decodeBody(body, pipe_offer.deserialize);
			return {
				kind: 'rendezvous',
				message: {
					kind: 'offer',
					token: checkToken(r.token),
					handle: r.handle,
				},
			};
		}
		case method.pipe_leave: {
			const r = decodeBody(body, pipe_leave.deserialize);
			return {
				kind: 'rendezvous',
				message: {
					kind: 'leave',
					token: checkToken(r.token),
					offerer: r.offerer,
				},
			};
		}
		case method.pipe_release:
			return {
				kind: 'rendezvous',
				message: {
					kind: 'release',
					id: decodeBody(body, pipe_release.deserialize).id,
				},
			};
		default:
			throw new PdsError('InvalidValue', `unknown internal method ${m}`);
	}
}
