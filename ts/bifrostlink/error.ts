import type { Input, Output } from '@deltarocks/pds-bytes-runtime';

export type ErrorEncoder = (data: unknown, output: Output) => void;
export type ErrorDecoder = (input: Input) => BifrostError<unknown>;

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
	| 'not_streaming'
	| 'bad_request'
	| 'internal'
	| 'protocol'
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

export type StreamErrorCode =
	| 'io'
	| 'decode'
	| 'protocol'
	| 'aborted'
	| 'truncated';

export class StreamError extends Error {
	override name = 'StreamError';
	readonly code: StreamErrorCode;

	constructor(code: StreamErrorCode, message: string, cause?: unknown) {
		super(message, cause !== undefined ? { cause } : undefined);
		this.code = code;
	}
}

export class BadRequestError extends Error {
	override name = 'BadRequestError';

	constructor(message: string, cause?: unknown) {
		super(message, cause !== undefined ? { cause } : undefined);
	}
}
