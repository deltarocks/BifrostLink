import type { ResourceId } from '../resource.ts';
import type { Duplex } from '../stream.ts';

export type PipeStream = Duplex;

export type PipeReport = { ok: string } | { error: string };

export interface PipeHost {
	connect(
		id: ResourceId,
		provider: string,
		ticket: Uint8Array,
		hint: string,
	): Promise<PipeStream> | null;
	report(id: ResourceId, result: PipeReport): void;
	join(
		ticket: Uint8Array,
		hint: string,
		signal?: AbortSignal,
	): Promise<PipeStream>;
	leave(ticket: Uint8Array): void;
	sent(ticket: Uint8Array, destination: Uint8Array): void;
}

export const SESSION = 'session';
