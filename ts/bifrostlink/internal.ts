import * as linkErrors from './errors/mod.ts';
import { Input, Output } from '@deltarocks/pds-bytes-runtime';
import * as add_forwarded from './generated/bifrostlink/Internal/add_forwarded/Request.ts';
import * as cancel_request from './generated/bifrostlink/Internal/cancel_request/Request.ts';
import * as cap_release from './generated/bifrostlink/Internal/cap_release/Request.ts';
import * as cap_revoke from './generated/bifrostlink/Internal/cap_revoke/Request.ts';
import * as cap_sync_req from './generated/bifrostlink/Internal/cap_sync/Request.ts';
import * as cap_sync_resp from './generated/bifrostlink/Internal/cap_sync/Response.ts';
import type * as CapSyncEntry from './generated/CapSyncEntry.ts';
import type * as CapSyncStatus from './generated/CapSyncStatus.ts';
import type * as WireError from './generated/WireError.ts';
import * as datagram from './generated/bifrostlink/Internal/datagram/Request.ts';
import * as finish_promise from './generated/bifrostlink/Internal/finish_promise/Request.ts';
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
import type { Ty as CapId } from './generated/CapId.ts';
import type { Ty as RequestId } from './generated/RequestId.ts';
import type * as Header_body_request_target from './generated/Header_body_request_target.ts';
import type * as ResponseStatus from './generated/ResponseStatus.ts';
import type * as RpcFailure from './generated/RpcFailure.ts';
import { RpcError } from './error.ts';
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
		throw new linkErrors.TrailingBytes.Error();
	}
	return value;
}

function encode<T>(value: T, serialize: (v: T, o: Output) => void): Uint8Array {
	const output = new Output();
	serialize(value, output);
	return output.into_inner();
}

const UNSTAMPED = { index: 0, at: 0 };

export type CallTarget = Header_body_request_target.Ty;

export function request(
	target: CallTarget | number,
	method: number,
	rid: number | null,
	body: Uint8Array,
	bulk = false,
	trackPromise = false,
): Uint8Array {
	const resolvedTarget: CallTarget = typeof target === 'number'
		? { kind: 'service', value: target }
		: target;
	return encode<Header.Ty>({
		body: {
			kind: 'request',
			value: {
				sender: UNSTAMPED,
				receiver: UNSTAMPED,
				target: resolvedTarget,
				method,
				rid: rid === null
					? { kind: 'none' }
					: { kind: 'some', value: rid as RequestId },
				bulk,
				track_promise: trackPromise,
				body,
			},
		},
	}, Header.serialize);
}

export function response(
	rid: number,
	status: ResponseStatus.Ty,
	bulk = false,
): Uint8Array {
	return encode<Header.Ty>({
		body: {
			kind: 'response',
			value: {
				rid: rid as RequestId,
				from: UNSTAMPED,
				to: UNSTAMPED,
				bulk,
				status,
			},
		},
	}, Header.serialize);
}

export function responseOk(
	rid: number,
	body: Uint8Array,
	bulk = false,
): Uint8Array {
	return response(rid, { kind: 'ok', value: body }, bulk);
}

export function responseThrown(
	rid: number,
	id: number,
	name: string,
	message: string,
	body: Uint8Array,
	bulk = false,
): Uint8Array {
	return response(
		rid,
		{ kind: 'thrown', value: { id, name, message, body } },
		bulk,
	);
}

export function responseFailed(
	rid: number,
	failure: RpcFailure.Ty,
	bulk = false,
): Uint8Array {
	return response(rid, { kind: 'failed', value: failure }, bulk);
}

export function responseWireError(
	rid: number,
	error: WireError.Ty,
	bulk = false,
): Uint8Array {
	if (error.kind === 'thrown') {
		return responseThrown(
			rid,
			error.value.id,
			error.value.name,
			error.value.message,
			error.value.body,
			bulk,
		);
	}
	return responseFailed(rid, error.value, bulk);
}

export function failureToRpcError(failure: RpcFailure.Ty): RpcError {
	switch (failure.kind) {
		case 'unknown_service':
			return new RpcError('unknown_service', 'unknown service');
		case 'unknown_method':
			return new RpcError('unknown_method', 'unknown method');
		case 'bad_request':
			return new RpcError('bad_request', failure.value);
		case 'cancelled':
			return new RpcError('cancelled', 'request cancelled');
		case 'internal':
			return new RpcError('internal', failure.value);
		case 'protocol':
			return new RpcError('protocol', failure.value);
		case 'unknown_capability':
			return new RpcError('unknown_capability', 'unknown capability');
		case 'broken_promise':
			return new RpcError('broken_promise', failure.value);
		case 'revoked':
			return new RpcError('revoked', failure.value);
		case 'lagged':
			return new RpcError('lagged', 'stream lagged');
		case 'expired':
			return new RpcError('expired', 'expired');
	}
}

export function requestLane(
	from: Key,
	to: Key,
	target: CallTarget,
	bulk: boolean,
): Lane {
	if (!bulk || target.kind === 'promise') {
		return CONTROL;
	}
	const key = target.kind === 'service'
		? 'svc:' + target.value
		: 'cap:' + target.value;
	return { kind: 'bulk', flow: 'b:' + from + ':' + to + ':' + key };
}

export function responseLane(
	from: Key,
	to: Key,
	rid: number,
	bulk: boolean,
	ownerCap: CapId | null = null,
): Lane {
	if (!bulk) {
		return CONTROL;
	}
	const key = ownerCap !== null ? 'cap:' + ownerCap : 'r:' + rid;
	return { kind: 'bulk', flow: 'b:' + from + ':' + to + ':' + key };
}

function message<T>(
	m: number,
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
		rtt,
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
		rtt,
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
		{ rid: rid as RequestId },
		cancel_request.serialize,
	);
}

export function capRelease(
	id: CapId,
	count: number,
): Uint8Array {
	return message(
		method.cap_release,
		{ id, count },
		cap_release.serialize,
	);
}

export function capRevoke(id: CapId, reason: WireError.Ty): Uint8Array {
	return message(method.cap_revoke, { id, reason }, cap_revoke.serialize);
}

export function capSync(rid: number, caps: CapSyncEntry.Ty[]): Uint8Array {
	return request(
		ID,
		method.cap_sync,
		rid,
		encode({ caps }, cap_sync_req.serialize),
	);
}

export function encodeCapSyncResponse(
	statuses: CapSyncStatus.Ty[],
): Uint8Array {
	return encode(statuses, cap_sync_resp.serialize);
}

export function decodeCapSyncResponse(body: Uint8Array): CapSyncStatus.Ty[] {
	return decodeBody(body, cap_sync_resp.deserialize);
}

export function finishPromise(
	rid: number,
): Uint8Array {
	return message(
		method.finish_promise,
		{ rid: rid as RequestId },
		finish_promise.serialize,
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
		frame,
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

export function isDatagram(target: CallTarget, m: number): boolean {
	return target.kind === 'service' && target.value === ID &&
		m === method.datagram;
}

export function isRoute(m: number): boolean {
	return m === method.add_forwarded || m === method.update_forwarded ||
		m === method.remove_forwarded;
}

export function datagramFlow(sender: Key, receiver: Key): Flow {
	return `d:${sender}:${receiver}`;
}

export function forwardLane(
	target: CallTarget,
	m: number,
	sender: Key,
	receiver: Key,
	body: Uint8Array,
): Lane {
	if (
		target.kind !== 'service' || target.value !== ID || m !== method.pipe_frame
	) {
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
	| { kind: 'cancel_request'; rid: number }
	| { kind: 'cap_release'; id: CapId; count: number }
	| { kind: 'cap_revoke'; id: CapId; reason: WireError.Ty }
	| { kind: 'cap_sync'; caps: CapSyncEntry.Ty[] }
	| { kind: 'finish_promise'; rid: number }
	| { kind: 'resource_dropped'; id: ResourceId }
	| { kind: 'pipe_connected'; id: ResourceId; provider: string }
	| { kind: 'pipe_failed'; id: ResourceId; error: string }
	| { kind: 'pipe_frame'; id: ResourceId; fromOfferer: boolean; frame: Frame }
	| { kind: 'datagram'; channel: bigint; payload: Uint8Array }
	| { kind: 'rendezvous'; message: Message };

export function decode(m: number, body: Uint8Array): Incoming {
	switch (m) {
		case method.add_forwarded: {
			const r = decodeBody(body, add_forwarded.deserialize);
			return {
				kind: 'add_forwarded',
				index: r.index,
				to: r.to,
				rtt: r.rtt,
				path: r.path,
			};
		}
		case method.update_forwarded: {
			const r = decodeBody(body, update_forwarded.deserialize);
			return {
				kind: 'update_forwarded',
				index: r.index,
				rtt: r.rtt,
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
				frame: r.frame,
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
		case method.cap_release: {
			const r = decodeBody(body, cap_release.deserialize);
			return { kind: 'cap_release', id: r.id, count: r.count };
		}
		case method.cap_revoke: {
			const r = decodeBody(body, cap_revoke.deserialize);
			return { kind: 'cap_revoke', id: r.id, reason: r.reason };
		}
		case method.cap_sync: {
			const r = decodeBody(body, cap_sync_req.deserialize);
			return { kind: 'cap_sync', caps: r.caps };
		}
		case method.finish_promise: {
			const r = decodeBody(body, finish_promise.deserialize);
			return { kind: 'finish_promise', rid: r.rid };
		}
		default:
			throw new linkErrors.UnknownMethod.Error();
	}
}
