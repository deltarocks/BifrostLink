import {
	type Input,
	type Output,
	PdsError,
} from '@deltarocks/pds-bytes-runtime';
import * as PipeHandle from '../generated/PipeHandle.ts';
import { log } from '../log.ts';
import {
	decodePipeHost,
	encodeDestination,
	type ResourceId,
} from '../resource.ts';
import { abortable, type AsyncQueue } from '../stream.ts';
import type { PipeHost, PipeStream } from './host.ts';
import { RENDEZVOUS } from './rendezvous.ts';

export type { PipeStream } from './host.ts';

export type PipeOffer = {
	ticket: Uint8Array;
	accept: Promise<PipeStream>;
};

export interface PipeProvider<A> {
	offer?(to: A, hint: string): Promise<PipeOffer | null>;
	connect?(from: A, ticket: Uint8Array, hint: string): Promise<PipeStream>;
}

export interface PipeCarrier<A> {
	open(peer: A, hint: string): Promise<PipeStream>;
}

export type Outcome =
	| { kind: 'connected'; provider: string }
	| { kind: 'failed'; error: string }
	| { kind: 'unreachable' };

type Candidate = { provider: string; ticket: Uint8Array };

type State =
	| {
		kind: 'offered';
		id: ResourceId;
		to: Uint8Array;
		hint: string;
		candidates: Candidate[];
		forget: (() => void) | null;
	}
	| {
		kind: 'received';
		id: ResourceId;
		hint: string;
		candidates: Candidate[];
		host: PipeHost;
		armed: boolean;
	}
	| {
		kind: 'end';
		hint: string;
		candidates: Candidate[];
		host: PipeHost;
		armed: boolean;
	};

type Held = { finalize: (() => void) | null };

const finalizer = new FinalizationRegistry<Held>((held) => {
	const finalize = held.finalize;
	held.finalize = null;
	finalize?.();
});

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
	return a.length === b.length && a.every((v, i) => v === b[i]);
}

const DROPPED = 'dropped without connecting';

export function closeStream(stream: PipeStream): void {
	stream.readable.cancel().catch(() => {});
	stream.writable.abort().catch(() => {});
}

export class Pipe {
	#state: State;
	#held: Held;

	private constructor(state: State) {
		this.#state = state;
		this.#held = { finalize: null };
		this.#rearm();
	}

	#rearm() {
		const state = this.#state;
		if (state.kind === 'offered' && state.forget !== null) {
			this.#held.finalize = state.forget;
		} else if (state.kind === 'received' && state.armed) {
			const { id, host } = state;
			this.#held.finalize = () => host.report(id, { error: DROPPED });
		} else if (state.kind === 'end' && state.armed) {
			const { host, candidates } = state;
			this.#held.finalize = () => host.leave(candidates[0].ticket);
		} else {
			this.#held.finalize = null;
		}
		finalizer.unregister(this);
		if (this.#held.finalize !== null) {
			finalizer.register(this, this.#held, this);
		}
	}

	static offered(
		id: ResourceId,
		to: Uint8Array,
		hint: string,
		candidates: Array<[string, Uint8Array]>,
		forget: () => void,
	): Pipe {
		return new Pipe({
			kind: 'offered',
			id,
			to,
			hint,
			candidates: candidates.map(([provider, ticket]) => ({
				provider,
				ticket,
			})),
			forget,
		});
	}

	static received(
		id: ResourceId,
		hint: string,
		candidates: Candidate[],
		host: PipeHost,
	): Pipe {
		return new Pipe({
			kind: 'received',
			id,
			hint,
			candidates,
			host,
			armed: true,
		});
	}

	static end(ticket: Uint8Array, hint: string, host: PipeHost): Pipe {
		return new Pipe({
			kind: 'end',
			hint,
			candidates: [{ provider: RENDEZVOUS, ticket }],
			host,
			armed: true,
		});
	}

	static takeOffer(pipe: Pipe): PipeHandle.Ty {
		const state = pipe.#state;
		if (state.kind !== 'offered' || state.forget === null) {
			throw new Error('only an unsent offered pipe can be taken');
		}
		state.forget = null;
		pipe.#rearm();
		return Pipe.handle(pipe);
	}

	get id(): ResourceId {
		return this.#state.kind === 'end' ? 0n : this.#state.id;
	}

	get hint(): string {
		return this.#state.hint;
	}

	get providers(): string[] {
		return this.#state.candidates.map((c) => c.provider);
	}

	async connect(signal?: AbortSignal): Promise<PipeStream> {
		const state = this.#state;
		if (state.kind === 'offered') {
			throw new Error(
				'only a pipe end or a pipe received from a peer can be connected',
			);
		}
		if (!state.armed) {
			throw new Error('pipe is already connected, sent or dropped');
		}
		signal?.throwIfAborted();
		state.armed = false;
		this.#rearm();
		if (state.kind === 'end') {
			return await state.host.join(
				state.candidates[0].ticket,
				state.hint,
				signal,
			);
		}
		const errors: string[] = [];
		for (const { provider, ticket } of state.candidates) {
			if (signal?.aborted) {
				state.host.report(state.id, { error: DROPPED });
				throw signal.reason;
			}
			const connecting = state.host.connect(
				state.id,
				provider,
				ticket,
				state.hint,
			);
			if (connecting === null) {
				errors.push(`${provider}: not available here`);
				continue;
			}
			try {
				const stream = await abortable(connecting, signal, closeStream);
				state.host.report(state.id, { ok: provider });
				return stream;
			} catch (e) {
				if (signal?.aborted) {
					state.host.report(state.id, { error: DROPPED });
					throw signal.reason;
				}
				errors.push(`${provider}: ${e instanceof Error ? e.message : e}`);
			}
		}
		const error = errors.length === 0
			? 'no pipe candidates'
			: errors.join('; ');
		state.host.report(state.id, { error });
		throw new Error(error);
	}

	dispose(): void {
		const finalize = this.#held.finalize;
		this.#held.finalize = null;
		finalizer.unregister(this);
		if (this.#state.kind === 'offered') {
			this.#state.forget = null;
		} else {
			this.#state.armed = false;
		}
		finalize?.();
	}

	[Symbol.dispose](): void {
		this.dispose();
	}

	static serialize(pipe: Pipe, output: Output): void {
		const state = pipe.#state;
		if (state.kind === 'received') {
			throw new PdsError('InvalidValue', 'a received pipe can not be sent on');
		}
		const destination = encodeDestination();
		if (destination === null) {
			throw new PdsError(
				'InvalidValue',
				'a pipe can only be serialized inside a bifrostlink message',
			);
		}
		if (state.kind === 'end') {
			if (!state.armed) {
				throw new PdsError(
					'InvalidValue',
					'pipe end already sent or connected',
				);
			}
			state.armed = false;
			pipe.#rearm();
			state.host.sent(state.candidates[0].ticket, destination);
			PipeHandle.serialize(handle(pipe), output);
			return;
		}
		if (!sameBytes(destination, state.to)) {
			throw new PdsError(
				'InvalidValue',
				'a pipe can only be sent to the peer it was offered to',
			);
		}
		if (state.forget === null) {
			throw new PdsError('InvalidValue', 'pipe already sent');
		}
		state.forget = null;
		pipe.#rearm();
		PipeHandle.serialize(handle(pipe), output);
	}

	static handle(pipe: Pipe): PipeHandle.Ty {
		const state = pipe.#state;
		return {
			id: pipe.id,
			hint: state.hint,
			candidates: state.candidates.map((c) => ({
				provider: c.provider,
				ticket: c.ticket,
			})),
		};
	}
}

function handle(pipe: Pipe): PipeHandle.Ty {
	return Pipe.handle(pipe);
}

export function serialize(pipe: Pipe, output: Output): void {
	Pipe.serialize(pipe, output);
}

export function size_of(pipe: Pipe): number {
	return PipeHandle.size_of(handle(pipe));
}

export function deserialize(input: Input): Pipe {
	const decoded = PipeHandle.deserialize(input);
	const host = decodePipeHost();
	if (host === null) {
		throw new PdsError(
			'InvalidValue',
			'a pipe can only be deserialized inside a bifrostlink message',
		);
	}
	const [only] = decoded.candidates;
	if (decoded.candidates.length === 1 && only.provider === RENDEZVOUS) {
		return Pipe.end(only.ticket, decoded.hint, host);
	}
	return Pipe.received(decoded.id, decoded.hint, decoded.candidates, host);
}

type Tagged =
	| {
		kind: 'candidate';
		index: number;
		provider: string;
		result: PromiseSettledResult<PipeStream>;
	}
	| { kind: 'outcome'; outcome: Outcome | null };

function settle(
	index: number,
	provider: string,
	promise: Promise<PipeStream>,
): Promise<Tagged> {
	return promise.then(
		(value) => ({
			kind: 'candidate',
			index,
			provider,
			result: { status: 'fulfilled', value },
		}),
		(reason) => ({
			kind: 'candidate',
			index,
			provider,
			result: { status: 'rejected', reason },
		}),
	);
}

export class PipeAccept {
	#candidates: Array<[string, Promise<PipeStream>]>;
	#outcome: AsyncQueue<Outcome>;
	#forget: () => void;
	#held: Held;
	#used = false;

	constructor(
		candidates: Array<[string, Promise<PipeStream>]>,
		outcome: AsyncQueue<Outcome>,
		forget: () => void,
	) {
		this.#candidates = candidates;
		this.#outcome = outcome;
		this.#forget = forget;
		this.#held = { finalize: forget };
		finalizer.register(this, this.#held, this);
	}

	get providers(): string[] {
		return this.#candidates.map(([p]) => p);
	}

	dispose(): void {
		const finalize = this.#held.finalize;
		this.#held.finalize = null;
		finalizer.unregister(this);
		finalize?.();
	}

	[Symbol.dispose](): void {
		this.dispose();
	}

	async accept(): Promise<PipeStream> {
		if (this.#used) {
			throw new Error('pipe accept was already used');
		}
		this.#used = true;
		const pending = new Map<number, Promise<Tagged>>();
		this.#candidates.forEach(([provider, promise], index) =>
			pending.set(index, settle(index, provider, promise))
		);
		const settleLoser = (promise: Promise<Tagged>) =>
			promise.then((t) => {
				if (t.kind === 'candidate' && t.result.status === 'fulfilled') {
					closeStream(t.result.value);
				}
			});
		let winner: string | null = null;
		let outcome: Promise<Tagged> | null = this.#outcome.next().then((
			outcome,
		) => ({ kind: 'outcome', outcome }));
		let lastError: Error | null = null;
		try {
			while (true) {
				if (pending.size === 0 && outcome === null) {
					throw lastError ?? new Error('no pipe candidate is left to accept');
				}
				const event = await Promise.race(
					outcome === null ? pending.values() : [...pending.values(), outcome],
				);
				if (event.kind === 'candidate') {
					pending.delete(event.index);
					const { provider, result } = event;
					if (result.status === 'fulfilled') {
						if (winner === null || winner === provider) {
							return result.value;
						}
						closeStream(result.value);
						continue;
					}
					const reason = result.reason;
					const error = new Error(
						`${provider}: ${reason instanceof Error ? reason.message : reason}`,
					);
					if (winner === provider) {
						throw error;
					}
					lastError = error;
					continue;
				}
				const got = event.outcome;
				if (got === null) {
					outcome = null;
					if (winner === null) {
						throw new Error('pipe dropped before the peer connected');
					}
					continue;
				}
				outcome = this.#outcome.next().then((outcome) => ({
					kind: 'outcome',
					outcome,
				}));
				if (got.kind === 'connected') {
					for (const [index, promise] of [...pending]) {
						if (this.#candidates[index][0] !== got.provider) {
							pending.delete(index);
							settleLoser(promise);
						}
					}
					if (pending.size === 0) {
						throw new Error(
							`peer connected over ${got.provider}, which was not offered`,
						);
					}
					winner = got.provider;
				} else if (got.kind === 'failed') {
					throw new Error(got.error);
				} else {
					throw new Error('peer became unreachable before connecting the pipe');
				}
			}
		} finally {
			for (const loser of pending.values()) {
				settleLoser(loser);
			}
			this.dispose();
			log.debug('pipe accept settled');
		}
	}
}
