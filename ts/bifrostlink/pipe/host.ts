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
}

export const SESSION = 'session';
