import { Handshake, KeyPair, method } from './lib/bifrostlink_noise.js';

export {
	Handshake,
	KeyPair,
	method,
	Transport,
} from './lib/bifrostlink_noise.js';

const EMPTY = new Uint8Array(0);

/** What `@deltarocks/bifrostlink/hello` takes as a method. */
export interface NoiseMethod {
	readonly name: string;
	start(
		role: 'initiator' | 'responder',
		prologue: Uint8Array,
	): { step(received: Uint8Array | null): NoiseStep };
}

export type NoiseStep =
	| { send: Uint8Array; finished?: undefined }
	| { send?: Uint8Array; finished: NoiseOutcome };

export interface NoiseOutcome {
	key: Uint8Array;
	transport: {
		seal(message: Uint8Array): Uint8Array;
		open(sealed: Uint8Array): Uint8Array;
	};
}

function noise(
	own: 'initiator' | 'responder',
	begin: (prologue: Uint8Array) => Handshake,
	accepts: (key: Uint8Array) => boolean,
): NoiseMethod {
	return {
		name: method(),
		start(role, prologue) {
			if (role !== own) {
				throw new Error('the method was made for the other side of the link');
			}
			const handshake = begin(prologue);
			return {
				step(received) {
					if (received !== null) {
						// What it carries may have been sent before, and isn't used.
						handshake.read(received);
						if (!accepts(handshake.peer!)) {
							throw new Error("the key isn't accepted");
						}
					}
					const send = handshake.finished ? undefined : handshake.write(EMPTY);
					if (!handshake.finished) {
						return { send: send! };
					}
					const key = handshake.peer!;
					return { send, finished: { key, transport: handshake.finish() } };
				},
			};
		},
	};
}

/** For `connect`, to a peer whose key is known. */
export function noiseInitiator(
	key: KeyPair,
	responder: Uint8Array,
): NoiseMethod {
	const begin = (prologue: Uint8Array) =>
		Handshake.initiator(prologue, key, responder);
	return noise('initiator', begin, () => true);
}

/** For `accept`. Refuses peers whose key isn't accepted. */
export function noiseResponder(
	key: KeyPair,
	accepts: (key: Uint8Array) => boolean,
): NoiseMethod {
	const begin = (prologue: Uint8Array) => Handshake.responder(prologue, key);
	return noise('responder', begin, accepts);
}
