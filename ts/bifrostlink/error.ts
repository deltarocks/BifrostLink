import * as linkErrors from './errors/mod.ts';
import { Input, Output } from '@deltarocks/pds-bytes-runtime';
import type * as RpcFailure from './generated/RpcFailure.ts';
import type * as WireError from './generated/WireError.ts';

export type ErrorEncoder = (data: unknown, output: Output) => void;
export type ErrorDecoder = (input: Input) => BifrostError<unknown>;
export type WireErrorTy = WireError.Ty;

export abstract class BifrostError<T = unknown> extends Error {
	readonly errorId: number;
	readonly errorName: string;
	readonly data: T;

	constructor(errorId: number, errorName: string, message: string, data: T) {
		super(message);
		this.name = errorName;
		this.errorId = errorId;
		this.errorName = errorName;
		this.data = data;
	}
}

export type RpcErrorCode =
	| 'disconnected'
	| 'cancelled'
	| 'unknown_service'
	| 'unknown_method'
	| 'unknown_capability'
	| 'broken_promise'
	| 'bad_request'
	| 'internal'
	| 'protocol'
	| 'revoked'
	| 'lagged'
	| 'expired'
	| 'encode'
	| 'decode'
	| 'unknown_error'
	| 'malformed_error';

export type RpcErrorDetails = {
	errorId?: number;
	errorName?: string;
	remoteMessage?: string;
	body?: Uint8Array;
	cause?: unknown;
};

export class RpcError extends Error {
	override name = 'RpcError';
	readonly code: RpcErrorCode;
	readonly errorId?: number;
	readonly errorName?: string;
	readonly remoteMessage?: string;
	readonly body?: Uint8Array;

	constructor(code: RpcErrorCode, message: string, details?: RpcErrorDetails) {
		super(
			message,
			details?.cause !== undefined ? { cause: details.cause } : undefined,
		);
		this.code = code;
		this.errorId = details?.errorId;
		this.errorName = details?.errorName;
		this.remoteMessage = details?.remoteMessage;
		this.body = details?.body;
	}
}

export class BadRequestError extends Error {
	override name = 'BadRequestError';

	constructor(message: string, cause?: unknown) {
		super(message, cause !== undefined ? { cause } : undefined);
	}
}

export class RawThrownError extends Error {
	override name = 'RawThrownError';

	constructor(
		readonly errorId: number,
		readonly errorName: string,
		readonly remoteMessage: string,
		readonly body: Uint8Array,
	) {
		super(remoteMessage);
	}
}

export function wireFailureToRpcError(failure: RpcFailure.Ty): RpcError {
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

export function rpcErrorToWireError(err: RpcError): WireError.Ty {
	switch (err.code) {
		case 'unknown_service':
			return { kind: 'failure', value: { kind: 'unknown_service' } };
		case 'unknown_method':
			return { kind: 'failure', value: { kind: 'unknown_method' } };
		case 'unknown_capability':
			return { kind: 'failure', value: { kind: 'unknown_capability' } };
		case 'broken_promise':
			return {
				kind: 'failure',
				value: { kind: 'broken_promise', value: err.message },
			};
		case 'bad_request':
			return {
				kind: 'failure',
				value: { kind: 'bad_request', value: err.message },
			};
		case 'cancelled':
			return { kind: 'failure', value: { kind: 'cancelled' } };
		case 'protocol':
			return {
				kind: 'failure',
				value: { kind: 'protocol', value: err.message },
			};
		case 'revoked':
			return {
				kind: 'failure',
				value: { kind: 'revoked', value: err.message },
			};
		case 'lagged':
			return { kind: 'failure', value: { kind: 'lagged' } };
		case 'expired':
			return { kind: 'failure', value: { kind: 'expired' } };
		case 'unknown_error':
			return {
				kind: 'thrown',
				value: {
					id: err.errorId ?? 0,
					name: err.errorName ?? 'unknown',
					message: err.remoteMessage ?? err.message,
					body: err.body ?? new Uint8Array(0),
				},
			};
		default:
			return {
				kind: 'failure',
				value: { kind: 'internal', value: err.message },
			};
	}
}

export function errorToWireError(
	err: unknown,
	errorEncoders: ReadonlyMap<number, ErrorEncoder>,
): WireError.Ty {
	if (typeof err === 'string') {
		return { kind: 'failure', value: { kind: 'revoked', value: err } };
	}
	if (err instanceof BifrostError) {
		const encoder = errorEncoders.get(err.errorId);
		if (encoder !== undefined) {
			const out = new Output();
			encoder(err.data, out);
			return {
				kind: 'thrown',
				value: {
					id: err.errorId,
					name: err.errorName,
					message: err.message,
					body: out.into_inner(),
				},
			};
		}
		return {
			kind: 'failure',
			value: {
				kind: 'internal',
				value: `undeclared error ${err.errorName}: ${err.message}`,
			},
		};
	}
	if (err instanceof RawThrownError) {
		return {
			kind: 'thrown',
			value: {
				id: err.errorId,
				name: err.errorName,
				message: err.remoteMessage,
				body: err.body,
			},
		};
	}
	if (err instanceof BadRequestError) {
		return {
			kind: 'failure',
			value: { kind: 'bad_request', value: err.message },
		};
	}
	if (err instanceof RpcError) {
		return rpcErrorToWireError(err);
	}
	return {
		kind: 'failure',
		value: {
			kind: 'internal',
			value: err instanceof Error ? err.message : String(err),
		},
	};
}

export function wireErrorToError(
	wire: WireError.Ty,
	errorDecoders?: ReadonlyMap<number, ErrorDecoder>,
): Error {
	if (wire.kind === 'failure') {
		return wireFailureToRpcError(wire.value);
	}
	const { id, name, message, body } = wire.value;
	const decoder = errorDecoders?.get(id);
	if (decoder !== undefined) {
		try {
			const input = new Input(body);
			const err = decoder(input);
			if (input.remaining() !== 0) {
				throw new linkErrors.TrailingBytes.Error();
			}
			return err;
		} catch (cause) {
			return new RpcError(
				'malformed_error',
				`malformed remote error ${name}: ${message}`,
				{ errorId: id, errorName: name, remoteMessage: message, cause },
			);
		}
	}
	return new RpcError(
		'unknown_error',
		`unknown remote error ${name}: ${message}`,
		{ errorId: id, errorName: name, remoteMessage: message, body },
	);
}

export function brokenWireError(reason: string): WireError.Ty {
	return { kind: 'failure', value: { kind: 'broken_promise', value: reason } };
}
