import { PdsError } from '@deltarocks/pds-bytes-runtime';
import type * as PipeHandle from '../generated/PipeHandle.ts';
import type { Ty as ResourceId } from '../generated/ResourceId.ts';
import { type Key, keyOf } from '../key.ts';

export const RENDEZVOUS = 'rendezvous';

const TOKEN_BYTES = 16;

export type Ticket = {
	rendezvous: Uint8Array;
	token: Uint8Array;
	offerer: boolean;
};

export function encodeTicket(ticket: Ticket): Uint8Array {
	const out = new Uint8Array(1 + TOKEN_BYTES + ticket.rendezvous.length);
	out[0] = ticket.offerer ? 1 : 0;
	out.set(ticket.token, 1);
	out.set(ticket.rendezvous, 1 + TOKEN_BYTES);
	return out;
}

export function decodeTicket(bytes: Uint8Array): Ticket {
	if (bytes.length < 1 + TOKEN_BYTES || bytes[0] > 1) {
		throw new PdsError('InvalidValue', 'malformed pipe end ticket');
	}
	return {
		offerer: bytes[0] === 1,
		token: bytes.slice(1, 1 + TOKEN_BYTES),
		rendezvous: bytes.slice(1 + TOKEN_BYTES),
	};
}

export function checkToken(token: Uint8Array): Uint8Array {
	if (token.length !== TOKEN_BYTES) {
		throw new PdsError('InvalidValue', 'malformed pipe end token');
	}
	return token;
}

export function newToken(): Uint8Array {
	return crypto.getRandomValues(new Uint8Array(TOKEN_BYTES));
}

export type Message =
	| { kind: 'join'; token: Uint8Array; offerer: boolean }
	| {
		kind: 'joined';
		token: Uint8Array;
		offerer: boolean;
		peer: Uint8Array;
		handle: PipeHandle.Ty | null;
	}
	| { kind: 'join_failed'; token: Uint8Array; offerer: boolean; error: string }
	| { kind: 'offer'; token: Uint8Array; handle: PipeHandle.Ty }
	| { kind: 'leave'; token: Uint8Array; offerer: boolean }
	| { kind: 'release'; id: ResourceId };

export type Outgoing = Array<[Key, Message]>;

type Side =
	| { kind: 'unclaimed'; holder: Key | null }
	| { kind: 'joined'; holder: Key };

type Pending = { token: Uint8Array; offerer: Side; connector: Side };

function side(pending: Pending, offerer: boolean): Side {
	return offerer ? pending.offerer : pending.connector;
}

function setSide(pending: Pending, offerer: boolean, value: Side): void {
	if (offerer) {
		pending.offerer = value;
	} else {
		pending.connector = value;
	}
}

function fail(pending: Pending, error: string, out: Outgoing): void {
	for (const offerer of [true, false]) {
		const joined = side(pending, offerer);
		if (joined.kind === 'joined') {
			out.push([joined.holder, {
				kind: 'join_failed',
				token: pending.token,
				offerer,
				error,
			}]);
		}
	}
}

export class Broker {
	#pending = new Map<Key, Pending>();
	#bytesOf: (key: Key) => Uint8Array;

	constructor(bytesOf: (key: Key) => Uint8Array) {
		this.#bytesOf = bytesOf;
	}

	create(token: Uint8Array): void {
		this.#pending.set(keyOf(token), {
			token,
			offerer: { kind: 'unclaimed', holder: null },
			connector: { kind: 'unclaimed', holder: null },
		});
	}

	sent(token: Uint8Array, offerer: boolean, holder: Key): void {
		const pending = this.#pending.get(keyOf(token));
		if (pending !== undefined && side(pending, offerer).kind === 'unclaimed') {
			setSide(pending, offerer, { kind: 'unclaimed', holder });
		}
	}

	join(from: Key, token: Uint8Array, offerer: boolean): Outgoing {
		const refuse = (error: string): Outgoing => [[from, {
			kind: 'join_failed',
			token,
			offerer,
			error,
		}]];
		const pending = this.#pending.get(keyOf(token));
		if (pending === undefined) {
			return refuse('no such pipe, or its other end is gone');
		}
		if (side(pending, offerer).kind === 'joined') {
			return refuse('this pipe end is already connected');
		}
		setSide(pending, offerer, { kind: 'joined', holder: from });
		const first = pending.offerer;
		const second = pending.connector;
		if (first.kind !== 'joined' || second.kind !== 'joined') {
			return [];
		}
		const out: Outgoing = [[first.holder, {
			kind: 'joined',
			token,
			offerer: true,
			peer: this.#bytesOf(second.holder),
			handle: null,
		}]];
		if (first.holder === second.holder) {
			out.push([second.holder, {
				kind: 'joined',
				token,
				offerer: false,
				peer: this.#bytesOf(first.holder),
				handle: null,
			}]);
			this.#pending.delete(keyOf(token));
		}
		return out;
	}

	offer(from: Key, token: Uint8Array, handle: PipeHandle.Ty): Outgoing {
		const pending = this.#pending.get(keyOf(token));
		if (
			pending === undefined || pending.offerer.kind !== 'joined' ||
			pending.connector.kind !== 'joined' || pending.offerer.holder !== from
		) {
			return [];
		}
		this.#pending.delete(keyOf(token));
		return [[pending.connector.holder, {
			kind: 'joined',
			token,
			offerer: false,
			peer: this.#bytesOf(from),
			handle,
		}]];
	}

	leave(from: Key, token: Uint8Array, offerer: boolean): Outgoing {
		const out: Outgoing = [];
		const pending = this.#pending.get(keyOf(token));
		if (pending === undefined) {
			return out;
		}
		const leaving = side(pending, offerer);
		if (leaving.kind === 'joined' && leaving.holder !== from) {
			return out;
		}
		setSide(pending, offerer, { kind: 'unclaimed', holder: null });
		this.#pending.delete(keyOf(token));
		fail(pending, 'the other end of the pipe was dropped', out);
		return out;
	}

	unreachable(node: Key): Outgoing {
		const out: Outgoing = [];
		for (const [key, pending] of [...this.#pending]) {
			let lost = false;
			for (const offerer of [true, false]) {
				if (side(pending, offerer).holder === node) {
					setSide(pending, offerer, { kind: 'unclaimed', holder: null });
					lost = true;
				}
			}
			if (lost) {
				this.#pending.delete(key);
				fail(pending, 'the other end of the pipe became unreachable', out);
			}
		}
		return out;
	}

	get isEmpty(): boolean {
		return this.#pending.size === 0;
	}
}
