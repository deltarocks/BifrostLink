import { assert, assertEquals, assertRejects } from '@std/assert';
import {
	type CapControl,
	type CollectionBackend,
	type CollectionFrame,
	CollectionSink,
	mapBackend,
	type Pipe,
	type Rpc,
	RpcError,
	Stream,
	type StreamSink,
} from '../../mod.ts';
import { link, node, sleep, unlink, within } from '../../testing/mod.ts';
import * as workoholic from './generated/workoholic/mod.ts';

const enc = new TextEncoder();
const dec = new TextDecoder();

// ---------------------------------------------------------------------------
// Stubbed domain primitives (callback emitters, grants, logs, reactive store)
// ---------------------------------------------------------------------------

class Emitter<T> {
	#value: T;
	readonly #listeners = new Set<(value: T) => void>();

	constructor(initial: T) {
		this.#value = initial;
	}

	get current(): T {
		return this.#value;
	}

	set(value: T): void {
		this.#value = value;
		for (const listener of [...this.#listeners]) {
			listener(value);
		}
	}

	subscribe(listener: (value: T) => void): () => void {
		this.#listeners.add(listener);
		return () => {
			this.#listeners.delete(listener);
		};
	}

	get listenerCount(): number {
		return this.#listeners.size;
	}
}

/**
 * Bridge a callback emitter (`onSidebar`, `onEnv`, `onSize`, `onDocState`)
 * to a `watch` method. No overflow policy needs to be repeated — generated
 * code migrates the initial `sink.push` into `conflate` automatically.
 */
function watchFromEmitter<T>(
	emitter: Emitter<T>,
	signal: AbortSignal,
): Stream<T> {
	return Stream.fromSink((sink) => {
		sink.push(emitter.current);
		return emitter.subscribe((value) => {
			sink.push(value);
		});
	}, { signal });
}

class GrantStore {
	readonly #grants: Set<string>;
	readonly #listeners = new Set<() => void>();

	constructor(initial: string[]) {
		this.#grants = new Set(initial);
	}

	has(grant: string): boolean {
		return this.#grants.has(grant);
	}

	grant(name: string): void {
		this.#grants.add(name);
		this.#notify();
	}

	revoke(name: string): void {
		this.#grants.delete(name);
		this.#notify();
	}

	onChange(listener: () => void): () => void {
		this.#listeners.add(listener);
		return () => {
			this.#listeners.delete(listener);
		};
	}

	#notify(): void {
		for (const listener of [...this.#listeners]) {
			listener();
		}
	}
}

// ---------------------------------------------------------------------------
// Stubbed server implementations matching workoholic + mobx-state-sync shapes
// ---------------------------------------------------------------------------

class TerminalHost implements workoholic.Terminal.Server {
	readonly sizeEmitter = new Emitter<workoholic.TermSize.Ty>({
		cols: 80,
		rows: 24,
	});
	readonly receivedInput: string[] = [];
	readonly #scrollback: Array<{ endOffset: bigint; data: Uint8Array }> = [];
	#offset = 0n;
	readonly #outputSinks = new Set<
		StreamSink<readonly [bigint, Uint8Array]>
	>();
	released = 0;

	constructor(readonly id: string) {}

	resumeId(): Uint8Array {
		return enc.encode(`term:${this.id}`);
	}

	onRelease(): void {
		this.released++;
	}

	writeOutput(text: string): bigint {
		const data = enc.encode(text);
		this.#offset += BigInt(data.byteLength);
		const cursor = this.#offset;
		this.#scrollback.push({ endOffset: cursor, data });
		for (const sink of [...this.#outputSinks]) {
			if (sink.push([cursor, data] as const) === 'closed') {
				this.#outputSinks.delete(sink);
			}
		}
		return cursor;
	}

	output(
		_request: Record<string, never>,
		after: bigint | undefined,
		signal: AbortSignal,
	): Stream<readonly [bigint, Uint8Array]> {
		// Inherits schema `coalesce(65536)` automatically and encodes `checkpoint`
		// cursor lazily with compile-time type safety (`bigint | Uint8Array`).
		return Stream.fromSink<readonly [bigint, Uint8Array]>((sink) => {
			sink.checkpoint(after ?? 0n);
			for (const chunk of this.#scrollback) {
				if (after === undefined || chunk.endOffset > after) {
					sink.push([chunk.endOffset, chunk.data] as const);
				}
			}
			this.#outputSinks.add(sink);
			return () => this.#outputSinks.delete(sink);
		}, { signal });
	}

	size(
		_request: Record<string, never>,
		signal: AbortSignal,
	): Stream<workoholic.TermSize.Ty> {
		return watchFromEmitter(this.sizeEmitter, signal);
	}

	input({ data }: { data: Uint8Array }): void {
		this.receivedInput.push(dec.decode(data));
	}
}

class DisplayHost implements workoholic.Display.Server {
	ctrl: CapControl<workoholic.Display.Error> | null = null;
	released = 0;
	viewerClosed!: Promise<void>;
	#resolveViewerClosed!: () => void;
	activeViewers = 0;

	constructor(
		readonly id: string,
		readonly rpc: Rpc<number>,
		readonly peer: number,
	) {
		this.viewerClosed = new Promise<void>((r) => {
			this.#resolveViewerClosed = r;
		});
	}

	onRelease(): void {
		this.released++;
	}

	async attach(): Promise<Pipe> {
		const [pipe, accept] = await this.rpc.remote(this.peer).pipe(
			`vnc:${this.id}`,
		);
		this.activeViewers++;
		accept.accept().then(async (stream) => {
			const writer = stream.writable.getWriter();
			try {
				await writer.write(enc.encode('RFB 003.008\n'));
				for await (const _chunk of stream.readable) {
					// ignore mouse/key frames in stub
				}
			} catch {
				// closed/aborted by revocation
			} finally {
				this.activeViewers--;
				this.#resolveViewerClosed();
				writer.releaseLock();
			}
		}, () => {
			this.activeViewers--;
			this.#resolveViewerClosed();
		});
		return pipe;
	}
}

class DocumentHost implements workoholic.Document.Server {
	readonly stateEmitter = new Emitter<workoholic.DocState.Ty>({
		dirty: false,
		read_only: false,
		revision: 0n,
	});
	readonly #ops: Array<{ rev: bigint; data: Uint8Array }> = [];
	readonly #eventSinks = new Set<StreamSink<readonly [bigint, Uint8Array]>>();
	#rev = 0n;
	released = 0;

	constructor(readonly path: string) {}

	resumeId(): Uint8Array {
		return enc.encode(`doc:${this.path}`);
	}

	onRelease(): void {
		this.released++;
	}

	broadcastOp(text: string): bigint {
		const data = enc.encode(text);
		this.#rev++;
		const rev = this.#rev;
		this.#ops.push({ rev, data });
		this.stateEmitter.set({
			dirty: true,
			read_only: false,
			revision: rev,
		});
		for (const sink of [...this.#eventSinks]) {
			if (sink.push([rev, data] as const) === 'closed') {
				this.#eventSinks.delete(sink);
			}
		}
		return rev;
	}

	state(
		_request: Record<string, never>,
		signal: AbortSignal,
	): Stream<workoholic.DocState.Ty> {
		return watchFromEmitter(this.stateEmitter, signal);
	}

	events(
		_request: Record<string, never>,
		after: bigint | undefined,
		signal: AbortSignal,
	): Stream<readonly [bigint, Uint8Array]> {
		return Stream.fromSink<readonly [bigint, Uint8Array]>((sink) => {
			sink.checkpoint(after ?? 0n);
			const backlog = this.#ops.filter((op) =>
				after === undefined || op.rev > after
			);
			void (async () => {
				for (const op of backlog) {
					try {
						await sink.send([op.rev, op.data] as const, signal);
					} catch {
						return;
					}
				}
			})();
			this.#eventSinks.add(sink);
			return () => this.#eventSinks.delete(sink);
		}, { signal });
	}

	packet({ data }: { data: Uint8Array }): void {
		this.broadcastOp(dec.decode(data));
	}
}

class WorkspaceHost implements workoholic.Workspace.Server {
	readonly envEmitter = new Emitter<workoholic.EnvInfo.Ty>({
		branch: 'main',
		dirty: false,
	});
	readonly agentsMap = new Map<string, workoholic.AgentInfo.Ty>([
		['a1', { name: 'codex', status: 'idle' }],
		['a2', { name: 'reviewer', status: 'running' }],
	]);
	readonly treeMap = new Map<string, workoholic.DirEntry.Ty>([
		['README.md', { is_dir: false, size: 1200n }],
		['src', { is_dir: true, size: 0n }],
	]);
	readonly #treeSinks = new Set<
		CollectionSink<string, workoholic.DirEntry.Ty>
	>();
	readonly #buildLog: Array<readonly [number, string]> = [];
	readonly #buildLogSinks = new Set<StreamSink<readonly [number, string]>>();
	readonly #agentEvents = new Map<
		string,
		Array<readonly [number, workoholic.AgentEvent.Ty]>
	>();
	readonly #agentEventSinks = new Map<
		string,
		Set<StreamSink<readonly [number, workoholic.AgentEvent.Ty]>>
	>();

	readonly documents = new Map<string, DocumentHost>();
	readonly #docControls = new Set<CapControl<workoholic.Document.Error>>();
	readonly terminals = new Map<string, TerminalHost>();
	readonly displays = new Map<string, DisplayHost>();

	ctrl: CapControl<workoholic.Workspace.Error> | null = null;
	released = 0;

	constructor(
		readonly id: string,
		readonly grants: GrantStore,
		readonly rpc: Rpc<number>,
		readonly peer: number,
	) {}

	resumeId(): Uint8Array {
		return enc.encode(`ws:${this.id}`);
	}

	onRelease(): void {
		this.released++;
		for (const ctrl of this.#docControls) {
			ctrl.revoke('workspace closed');
		}
		this.#docControls.clear();
	}

	appendBuildLog(line: string): number {
		const seq = this.#buildLog.length + 1;
		const entry = [seq, line] as const;
		this.#buildLog.push(entry);
		for (const sink of [...this.#buildLogSinks]) {
			if (sink.push(entry) === 'closed') {
				this.#buildLogSinks.delete(sink);
			}
		}
		return seq;
	}

	pushAgentEvent(agentId: string, ev: workoholic.AgentEvent.Ty): number {
		let list = this.#agentEvents.get(agentId);
		if (list === undefined) {
			list = [];
			this.#agentEvents.set(agentId, list);
		}
		const seq = list.length + 1;
		const entry = [seq, ev] as const;
		list.push(entry);
		const sinks = this.#agentEventSinks.get(agentId);
		if (sinks !== undefined) {
			for (const sink of [...sinks]) {
				const res = sink.push(entry);
				if (res !== 'ok') {
					sinks.delete(sink);
				}
			}
		}
		return seq;
	}

	upsertTreeEntry(path: string, entry: workoholic.DirEntry.Ty): void {
		this.treeMap.set(path, entry);
		for (const sink of [...this.#treeSinks]) {
			if (sink.upsert(path, entry) === 'closed') {
				this.#treeSinks.delete(sink);
			}
		}
	}

	removeTreeEntry(path: string): void {
		this.treeMap.delete(path);
		for (const sink of [...this.#treeSinks]) {
			if (sink.remove(path) === 'closed') {
				this.#treeSinks.delete(sink);
			}
		}
	}

	environment(
		_request: Record<string, never>,
		signal: AbortSignal,
	): Stream<workoholic.EnvInfo.Ty> {
		return watchFromEmitter(this.envEmitter, signal);
	}

	agents(
		_request: Record<string, never>,
		signal: AbortSignal,
	): Stream<CollectionFrame<string, workoholic.AgentInfo.Ty>> {
		return CollectionSink.from((sink) => {
			const sendCurrent = () => {
				sink.sendSnapshot(
					this.grants.has('agents') ? [...this.agentsMap.entries()] : [],
				);
			};
			sendCurrent();
			return this.grants.onChange(sendCurrent);
		}, { signal });
	}

	tree(
		_request: { dir: string },
		signal: AbortSignal,
	): Stream<CollectionFrame<string, workoholic.DirEntry.Ty>> {
		return CollectionSink.from((sink) => {
			sink.sendSnapshot([...this.treeMap.entries()]);
			this.#treeSinks.add(sink);
			return () => this.#treeSinks.delete(sink);
		}, { signal });
	}

	build_log(
		_request: Record<string, never>,
		after: number | undefined,
		signal: AbortSignal,
	): Stream<readonly [number, string]> {
		return Stream.fromSink<readonly [number, string]>((sink, streamSignal) => {
			sink.checkpoint(after ?? 0);
			this.#buildLogSinks.add(sink);
			const backlog = this.#buildLog.filter(([seq]) =>
				after === undefined || seq > after
			);
			void (async () => {
				for (const entry of backlog) {
					try {
						await sink.send(entry, streamSignal);
					} catch {
						return;
					}
				}
			})();
			return () => this.#buildLogSinks.delete(sink);
		}, { signal });
	}

	/**
	 * `lag(8)` + `resume: varu32`: live emitter uses non-blocking `sink.push`
	 * (tripping `lag(8)` if slow), while catch-up replay uses backpressured
	 * `await sink.send` so >8 missed events replay losslessly without re-lagging!
	 */
	agent_events(
		{ agent_id }: { agent_id: string },
		after: number | undefined,
		signal: AbortSignal,
	): Stream<readonly [number, workoholic.AgentEvent.Ty]> {
		if (!this.grants.has('agents')) {
			throw new workoholic.NoGrant.Error({ grants: ['agents'] });
		}
		return Stream.fromSink<readonly [number, workoholic.AgentEvent.Ty]>(
			(sink, streamSignal) => {
				sink.checkpoint(after ?? 0);
				let sinks = this.#agentEventSinks.get(agent_id);
				if (sinks === undefined) {
					sinks = new Set();
					this.#agentEventSinks.set(agent_id, sinks);
				}
				const unsubGrant = this.grants.onChange(() => {
					if (!this.grants.has('agents')) {
						sink.fail(new workoholic.NoGrant.Error({ grants: ['agents'] }));
					}
				});
				const history = this.#agentEvents.get(agent_id) ?? [];
				const missed = history.filter((entry) =>
					after === undefined || entry[0] > after
				);
				void (async () => {
					let lastSent = after ?? 0;
					for (const entry of missed) {
						try {
							await sink.send(entry, streamSignal);
							lastSent = entry[0];
						} catch {
							return;
						}
					}
					if (streamSignal.aborted) {
						return;
					}
					// Catch any events appended during async replay before registering live.
					const extra = (this.#agentEvents.get(agent_id) ?? []).filter((e) =>
						e[0] > lastSent
					);
					for (const entry of extra) {
						try {
							await sink.send(entry, streamSignal);
						} catch {
							return;
						}
					}
					if (!streamSignal.aborted) {
						sinks.add(sink);
					}
				})();
				return () => {
					unsubGrant();
					sinks.delete(sink);
				};
			},
			{ signal },
		);
	}

	open_document({ path }: { path: string }): workoholic.Document.Client {
		let doc = this.documents.get(path);
		if (doc === undefined) {
			doc = new DocumentHost(path);
			this.documents.set(path, doc);
		}
		const [client, ctrl] = workoholic.Document.Client.controlled(doc);
		this.#docControls.add(ctrl);
		return client;
	}

	open_terminal({ id }: { id: string }): workoholic.Terminal.Client {
		let term = this.terminals.get(id);
		if (term === undefined) {
			term = new TerminalHost(id);
			this.terminals.set(id, term);
		}
		return workoholic.Terminal.Client.local(term);
	}

	open_display({ id }: { id: string }): workoholic.Display.Client {
		if (!this.grants.has('display')) {
			throw new workoholic.NoGrant.Error({ grants: ['display'] });
		}
		const disp = new DisplayHost(id, this.rpc, this.peer);
		const [client, ctrl] = workoholic.Display.Client.controlled(disp);
		disp.ctrl = ctrl;
		this.displays.set(id, disp);
		const unsub = this.grants.onChange(() => {
			if (!this.grants.has('display')) {
				ctrl.revoke(new workoholic.NoGrant.Error({ grants: ['display'] }));
				unsub();
			}
		});
		return client;
	}
}

class SyncedStoreHost {
	#rev = 1n;
	#minCursor = 1n;
	#state: Record<string, unknown> = { count: 0, title: 'initial' };
	readonly #patches: Array<{ rev: bigint; patch: string }> = [];
	readonly #sinks = new Set<
		StreamSink<readonly [bigint, workoholic.SyncFrame.Ty]>
	>();

	applyPatch(patch: Record<string, unknown>): bigint {
		Object.assign(this.#state, patch);
		this.#rev++;
		const rev = this.#rev;
		const serialized = JSON.stringify(patch);
		this.#patches.push({ rev, patch: serialized });
		for (const sink of [...this.#sinks]) {
			if (
				sink.push([rev, { kind: 'patch', value: serialized }] as const) !== 'ok'
			) {
				this.#sinks.delete(sink);
			}
		}
		return rev;
	}

	expireBefore(rev: bigint): void {
		this.#minCursor = rev;
	}

	subscribe(
		after: bigint | undefined,
		signal: AbortSignal,
	): Stream<readonly [bigint, workoholic.SyncFrame.Ty]> {
		if (after !== undefined && after < this.#minCursor) {
			throw new RpcError(
				'expired',
				`store history before ${this.#minCursor} was compacted`,
			);
		}
		return Stream.fromSink<readonly [bigint, workoholic.SyncFrame.Ty]>(
			(sink) => {
				if (after === undefined) {
					sink.push(
						[
							this.#rev,
							{ kind: 'full_state', value: JSON.stringify(this.#state) },
						] as const,
					);
				} else {
					sink.checkpoint(after);
					for (const p of this.#patches) {
						if (p.rev > after) {
							sink.push([p.rev, { kind: 'patch', value: p.patch }] as const);
						}
					}
				}
				this.#sinks.add(sink);
				return () => this.#sinks.delete(sink);
			},
			{ signal },
		);
	}
}

class OfficeHost implements workoholic.Office.Server<number> {
	readonly sidebarEmitter = new Emitter<workoholic.Sidebar.Ty>({
		workspaces: ['wk-1'],
		active: 'wk-1',
	});
	readonly grants = new GrantStore(['view', 'agents', 'terminal', 'display']);
	readonly workspaces = new Map<string, WorkspaceHost>();
	readonly terminals = new Map<string, TerminalHost>();
	readonly stores = new Map<string, SyncedStoreHost>();

	constructor(readonly rpc: Rpc<number>, readonly peer: number) {
		const ws = new WorkspaceHost('wk-1', this.grants, rpc, peer);
		this.workspaces.set('wk-1', ws);
		this.stores.set('board', new SyncedStoreHost());
	}

	sidebar(
		_from: number,
		_request: Record<string, never>,
		signal: AbortSignal,
	): Stream<workoholic.Sidebar.Ty> {
		return watchFromEmitter(this.sidebarEmitter, signal);
	}

	attach(
		_from: number,
		{ workspace_id }: { workspace_id: string },
	): workoholic.Workspace.Client {
		const ws = this.workspaces.get(workspace_id);
		if (ws === undefined) {
			throw new workoholic.NotFound.Error({ name: workspace_id });
		}
		const [client, ctrl] = workoholic.Workspace.Client.controlled(ws);
		ws.ctrl = ctrl;
		return client;
	}

	synced_store(
		_from: number,
		{ store_id }: { store_id: string },
		after: bigint | undefined,
		signal: AbortSignal,
	): Stream<readonly [bigint, workoholic.SyncFrame.Ty]> {
		const store = this.stores.get(store_id);
		if (store === undefined) {
			throw new RpcError('expired', `unknown store ${store_id}`);
		}
		return store.subscribe(after, signal);
	}
}

function setupPair(graceMs = 5_000) {
	const tab = node(1, { capGraceMs: graceMs });
	const officeRpc = node(2, { capGraceMs: graceMs });
	const officeHost = new OfficeHost(officeRpc, 1);
	workoholic.Office.register_endpoints(officeHost, officeRpc);
	link(tab, officeRpc);
	const office = new workoholic.Office.Client(tab.remote(2));
	return { tab, officeRpc, officeHost, office };
}

async function waitUntil(
	pred: () => boolean,
	timeoutMs = 3_000,
): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!pred()) {
		if (Date.now() > deadline) {
			throw new Error('waitUntil timed out');
		}
		await sleep(10);
	}
}

// ---------------------------------------------------------------------------
// Shape 1: Tab-wide Office.sidebar() watch isolated from Workspace lifecycle
// ---------------------------------------------------------------------------

Deno.test('shape 1: office sidebar watch survives workspace dispose and link reconnect', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		using sidebar = office.sidebar();
		const first = await within(sidebar.ready());
		assertEquals(first, { workspaces: ['wk-1'], active: 'wk-1' });

		const ws = await within(office.attach({ workspace_id: 'wk-1' }));
		ws.dispose();
		await waitUntil(() => officeHost.workspaces.get('wk-1')!.released === 1);

		officeHost.sidebarEmitter.set({
			workspaces: ['wk-1', 'wk-2'],
			active: 'wk-2',
		});
		const next = await within(sidebar.changed());
		assertEquals(next, { workspaces: ['wk-1', 'wk-2'], active: 'wk-2' });
		assertEquals(sidebar.current, next);

		unlink(tab, officeRpc);
		officeHost.sidebarEmitter.set({
			workspaces: ['wk-1', 'wk-2', 'wk-3'],
			active: 'wk-3',
		});
		const resumedPromise = sidebar.changed();
		await sleep(30);
		link(tab, officeRpc);

		const resumed = await within(resumedPromise);
		assertEquals(resumed, {
			workspaces: ['wk-1', 'wk-2', 'wk-3'],
			active: 'wk-3',
		});
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 2: Workspace environment watch + grant-scoped agents collection
// ---------------------------------------------------------------------------

Deno.test('shape 2: workspace environment watch and grant-scoped agents refill on same link', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		using ws = await within(office.attach({ workspace_id: 'wk-1' }));
		const wsHost = officeHost.workspaces.get('wk-1')!;

		using env = ws.environment();
		assertEquals(await within(env.ready()), { branch: 'main', dirty: false });

		const agents = new Map<string, workoholic.AgentInfo.Ty>();
		using agentsStream = ws.agents();
		const initialAgents = await within(agentsStream.ready());
		assertEquals(initialAgents.length, 2);
		const driveDone = agentsStream.drive(mapBackend(agents)).catch(() => {});

		await waitUntil(() => agents.size === 2);
		assertEquals(agents.get('a1')?.name, 'codex');

		officeHost.grants.revoke('agents');
		await waitUntil(() => agents.size === 0);

		wsHost.envEmitter.set({ branch: 'feat/streams', dirty: true });
		assertEquals(await within(env.changed()), {
			branch: 'feat/streams',
			dirty: true,
		});

		officeHost.grants.grant('agents');
		await waitUntil(() => agents.size === 2);
		assertEquals(agents.get('a2')?.status, 'running');

		agentsStream.cancel();
		await driveDone;
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 3: Collection driving an identity-preserving reactive/MobX-like store
// ---------------------------------------------------------------------------

type ObservableRow = {
	readonly path: string;
	isDir: boolean;
	size: bigint;
	updates: number;
};

class ReactiveTreeStore
	implements CollectionBackend<string, workoholic.DirEntry.Ty> {
	readonly rows = new Map<string, ObservableRow>();
	resets = 0;
	created = 0;

	reset(entries: Array<readonly [string, workoholic.DirEntry.Ty]>): void {
		this.resets++;
		const incoming = new Set<string>();
		for (const [path, entry] of entries) {
			incoming.add(path);
			this.#upsert(path, entry);
		}
		for (const existing of [...this.rows.keys()]) {
			if (!incoming.has(existing)) {
				this.rows.delete(existing);
			}
		}
	}

	patch(
		ops: Array<
			| { kind: 'upsert'; key: string; value: workoholic.DirEntry.Ty }
			| { kind: 'remove'; key: string }
		>,
	): void {
		for (const op of ops) {
			if (op.kind === 'upsert') {
				this.#upsert(op.key, op.value);
			} else {
				this.rows.delete(op.key);
			}
		}
	}

	#upsert(path: string, entry: workoholic.DirEntry.Ty): void {
		const existing = this.rows.get(path);
		if (existing !== undefined) {
			existing.isDir = entry.is_dir;
			existing.size = entry.size;
			existing.updates++;
		} else {
			this.created++;
			this.rows.set(path, {
				path,
				isDir: entry.is_dir,
				size: entry.size,
				updates: 1,
			});
		}
	}
}

Deno.test('shape 3: tree collection ready() + identity-preserving reactive backend across reconnect', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		using ws = await within(office.attach({ workspace_id: 'wk-1' }));
		const wsHost = officeHost.workspaces.get('wk-1')!;

		const store = new ReactiveTreeStore();
		let resyncs = 0;
		using tree = ws.tree({ dir: '.' }, {
			onResync: () => {
				resyncs++;
			},
		});
		// ready() leaves Loading and preserves the initial reset for drive().
		const snap = await within(tree.ready());
		assertEquals(snap.length, 2);
		const driveDone = tree.drive(store).catch(() => {});

		await waitUntil(() => store.resets === 1);
		const readmeRow = store.rows.get('README.md')!;
		assertEquals(readmeRow.size, 1200n);

		wsHost.upsertTreeEntry('README.md', { is_dir: false, size: 1500n });
		wsHost.upsertTreeEntry('Cargo.toml', { is_dir: false, size: 400n });
		await waitUntil(() => store.rows.has('Cargo.toml'));
		assert(store.rows.get('README.md') === readmeRow);
		assertEquals(readmeRow.size, 1500n);

		unlink(tab, officeRpc);
		wsHost.removeTreeEntry('Cargo.toml');
		wsHost.upsertTreeEntry('Justfile', { is_dir: false, size: 900n });
		await sleep(30);
		link(tab, officeRpc);

		await waitUntil(() => store.resets === 2);
		assertEquals(resyncs, 1);
		assert(store.rows.get('README.md') === readmeRow);
		assert(!store.rows.has('Cargo.toml'));
		assertEquals(store.rows.get('Justfile')?.size, 900n);

		tree.cancel();
		await driveDone;
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 4: build_log (block + resume: u32) leaves Loading via checkpoint
// ---------------------------------------------------------------------------

Deno.test('shape 4: build_log (block + resume: u32) leaves loading on empty log and resumes cleanly', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		using ws = await within(office.attach({ workspace_id: 'wk-1' }));
		const wsHost = officeHost.workspaces.get('wk-1')!;

		using log = ws.build_log();
		await within(log.ready());
		assertEquals(log.lastCursor, 0);

		const received: string[] = [];
		wsHost.appendBuildLog('Compiling bifrostlink...');
		wsHost.appendBuildLog('Finished dev profile');
		received.push((await within(log.next())).value!);
		received.push((await within(log.next())).value!);
		assertEquals(received, [
			'Compiling bifrostlink...',
			'Finished dev profile',
		]);
		assertEquals(log.lastCursor, 2);

		unlink(tab, officeRpc);
		wsHost.appendBuildLog('Running tests');
		wsHost.appendBuildLog('ok');
		const nextLine = log.next();
		await sleep(30);
		link(tab, officeRpc);

		received.push((await within(nextLine)).value!);
		received.push((await within(log.next())).value!);
		assertEquals(received, [
			'Compiling bifrostlink...',
			'Finished dev profile',
			'Running tests',
			'ok',
		]);
		assertEquals(log.lastCursor, 4);
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 5: agent_events (lag + resume: u32) lossless replay + granular NoGrant
// ---------------------------------------------------------------------------

Deno.test('shape 5: agent_events auto-resyncs losslessly on lag and fails granularly with NoGrant', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		using ws = await within(office.attach({ workspace_id: 'wk-1' }));
		const wsHost = officeHost.workspaces.get('wk-1')!;

		using env = ws.environment();
		await within(env.ready());

		let resyncs = 0;
		using events = ws.agent_events({ agent_id: 'a1' }, {
			window: 1,
			onResync: () => {
				resyncs++;
			},
		});
		await within(events.ready());

		// Burst 20 events faster than lag(8): live sink.push trips Lagged,
		// ResumableStream resyncs from cursor 0, and server replays all 20
		// losslessly via backpressured `await sink.send(...)`!
		for (let i = 1; i <= 20; i++) {
			wsHost.pushAgentEvent('a1', { kind: 'msg', text: `ev-${i}` });
		}

		const got: string[] = [];
		for (let i = 0; i < 20; i++) {
			const step = await within(events.next());
			assert(!step.done);
			got.push(step.value.text);
		}
		assertEquals(got.length, 20);
		assertEquals(got[0], 'ev-1');
		assertEquals(got[19], 'ev-20');
		assert(resyncs >= 1, `expected lag resync, got ${resyncs}`);
		assertEquals(events.lastCursor, 20);

		// Revoke 'agents' grant: agent_events terminates with typed NoGrant,
		// while Workspace and its environment watch remain completely intact.
		const nextEv = events.next();
		officeHost.grants.revoke('agents');
		const err = await assertRejects(() => within(nextEv));
		assert(err instanceof workoholic.NoGrant.Error);
		assertEquals(err.data.grants, ['agents']);

		wsHost.envEmitter.set({ branch: 'still-alive', dirty: false });
		assertEquals(await within(env.changed()), {
			branch: 'still-alive',
			dirty: false,
		});
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 6: Terminal (coalesce + resume: u64 + registerResume + ReadableStream)
// ---------------------------------------------------------------------------

Deno.test('shape 6: terminal survives grace expiry via registerResume, supports toReadableByteStream, and fails input fast', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair(40);
	try {
		const wsHost = officeHost.workspaces.get('wk-1')!;
		let restoredTermCount = 0;

		// Ergonomic registerResume: return Server directly (or undefined).
		workoholic.Workspace.registerResume(officeRpc, (_from, id) => {
			return dec.decode(id) === 'ws:wk-1' ? wsHost : undefined;
		});
		workoholic.Terminal.registerResume(officeRpc, (_from, id) => {
			const key = dec.decode(id);
			if (!key.startsWith('term:')) return undefined;
			const term = wsHost.terminals.get(key.slice(5));
			if (term !== undefined) restoredTermCount++;
			return term;
		});

		using ws = await within(office.attach({ workspace_id: 'wk-1' }));
		using term = await within(ws.open_terminal({ id: 'tmux-0' }));
		const termHost = wsHost.terminals.get('tmux-0')!;

		using out = term.output();
		await within(out.ready());
		assertEquals(out.lastCursor, 0n);
		using size = term.size();
		assertEquals(await within(size.ready()), { cols: 80, rows: 24 });

		// Pipe ResumableStream<Uint8Array, bigint> directly as a Web ReadableStream!
		const reader = out.toReadableByteStream().getReader();
		termHost.writeOutput('$ ls\n');
		assertEquals(dec.decode((await within(reader.read())).value), '$ ls\n');
		assertEquals(out.lastCursor, 5n);

		unlink(tab, officeRpc);

		const inputErr = await assertRejects(
			() => term.input({ data: enc.encode('rm -rf /\n') }),
		);
		assert(inputErr instanceof RpcError);
		assertEquals(inputErr.code, 'disconnected');
		assertEquals(termHost.receivedInput, []);

		await sleep(80);
		termHost.writeOutput('Cargo.toml\n');
		termHost.writeOutput('README.md\n');
		termHost.sizeEmitter.set({ cols: 120, rows: 40 });

		const nextChunk = reader.read();
		const nextSize = size.changed();
		link(tab, officeRpc);

		let combined = '';
		while (!combined.includes('README.md\n')) {
			const step = await within(combined === '' ? nextChunk : reader.read());
			assert(!step.done);
			combined += dec.decode(step.value);
		}
		assertEquals(combined, 'Cargo.toml\nREADME.md\n');
		assertEquals(await within(nextSize), { cols: 120, rows: 40 });
		assert(restoredTermCount >= 1);

		await within(term.input({ data: enc.encode('pwd\n') }));
		assertEquals(termHost.receivedInput, ['pwd\n']);
		await reader.cancel();
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 7: Display.attach() => pipe auto-closed on Display.revoke(NoGrant)
// ---------------------------------------------------------------------------

Deno.test('shape 7: display.attach() pipe auto-closes on Display.revoke(NoGrant)', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		using ws = await within(office.attach({ workspace_id: 'wk-1' }));
		const wsHost = officeHost.workspaces.get('wk-1')!;

		using display = await within(ws.open_display({ id: 'vnc-1' }));
		const dispHost = wsHost.displays.get('vnc-1')!;

		const vncPipe = await within(display.attach());
		const stream = await within(vncPipe.connect());
		const reader = stream.readable.getReader();
		const greeting = await within(reader.read());
		assertEquals(dec.decode(greeting.value), 'RFB 003.008\n');
		assertEquals(dispHost.activeViewers, 1);

		officeHost.grants.revoke('display');

		await within(dispHost.viewerClosed);
		assertEquals(dispHost.activeViewers, 0);

		const readAfterRevoke = await within(
			reader.read().then(() => 'ended', () => 'errored'),
		);
		assert(readAfterRevoke === 'ended' || readAfterRevoke === 'errored');
		reader.releaseLock();
		vncPipe.dispose();

		using env = ws.environment();
		assertEquals(await within(env.ready()), { branch: 'main', dirty: false });
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 8: Document OT (watch + events + unary packet + onResync + cascade)
// ---------------------------------------------------------------------------

Deno.test('shape 8: document OT rebases unacked ops on onResync and cascades on workspace dispose', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		const ws = await within(office.attach({ workspace_id: 'wk-1' }));
		const wsHost = officeHost.workspaces.get('wk-1')!;

		const doc = await within(ws.open_document({ path: 'src/main.rs' }));
		const docHost = wsHost.documents.get('src/main.rs')!;

		using docState = doc.state();
		assertEquals((await within(docState.ready())).revision, 0n);

		const unackedLocalOps: string[] = [];
		let rebasedCount = 0;
		const receivedOps: string[] = [];

		const events = doc.events({
			onResync: () => {
				const pending = unackedLocalOps.splice(0);
				for (const op of pending) {
					rebasedCount++;
					void doc.packet({ data: enc.encode(op) });
				}
			},
		});
		await within(events.ready());

		await within(doc.packet({ data: enc.encode('ins:hello') }));
		receivedOps.push(dec.decode((await within(events.next())).value!));
		assertEquals(receivedOps, ['ins:hello']);

		unlink(tab, officeRpc);
		const localOp = 'ins:local-offline';
		try {
			await doc.packet({ data: enc.encode(localOp) });
			assert(false, 'expected packet to fail fast while detached');
		} catch (e) {
			assert(e instanceof RpcError && e.code === 'disconnected');
			unackedLocalOps.push(localOp);
		}
		docHost.broadcastOp('ins:remote-while-offline');

		await sleep(30);
		link(tab, officeRpc);

		receivedOps.push(dec.decode((await within(events.next())).value!));
		receivedOps.push(dec.decode((await within(events.next())).value!));
		assertEquals(rebasedCount, 1);
		assertEquals(receivedOps.sort(), [
			'ins:hello',
			'ins:local-offline',
			'ins:remote-while-offline',
		]);

		const nextAfterDispose = events.next().then(
			(r) => ({ ok: true as const, done: r.done }),
			(e) => ({ ok: false as const, e }),
		);
		ws.dispose();
		await waitUntil(() => docHost.released === 1);
		const cascadeStep = await within(nextAfterDispose);
		assert(!cascadeStep.ok, 'expected revoked error on workspace close');
		assert(cascadeStep.e instanceof RpcError);
		assertEquals(cascadeStep.e.code, 'revoked');
		assertEquals(cascadeStep.e.message, 'workspace closed');
	} finally {
		tab.close();
		officeRpc.close();
	}
});

// ---------------------------------------------------------------------------
// Shape 9: mobx-state-sync SyncedData with FullState / Patch + Expired recovery
// ---------------------------------------------------------------------------

Deno.test('shape 9: mobx-state-sync store recovers from Expired cursor with fresh FullState', async () => {
	const { tab, officeRpc, officeHost, office } = setupPair();
	try {
		const storeHost = officeHost.stores.get('board')!;
		let localState: Record<string, unknown> = {};
		let lastCursor: bigint | undefined;

		const applyFrame = (frame: workoholic.SyncFrame.Ty): void => {
			if (frame.kind === 'full_state') {
				localState = JSON.parse(frame.value);
			} else {
				Object.assign(localState, JSON.parse(frame.value));
			}
		};

		{
			using sub = office.synced_store({ store_id: 'board' });
			applyFrame((await within(sub.next())).value!);
			assertEquals(localState, { count: 0, title: 'initial' });

			storeHost.applyPatch({ count: 1 });
			applyFrame((await within(sub.next())).value!);
			assertEquals(localState, { count: 1, title: 'initial' });
			lastCursor = sub.lastCursor;
			assertEquals(lastCursor, 2n);
		}

		storeHost.applyPatch({ count: 2 });
		const latestRev = storeHost.applyPatch({ count: 3, title: 'compacted' });
		storeHost.expireBefore(latestRev);

		{
			using stale = office.synced_store(
				{ store_id: 'board' },
				{ after: lastCursor },
			);
			const err = await assertRejects(() => within(stale.ready()));
			assert(err instanceof RpcError);
			assertEquals(err.code, 'expired');
		}

		{
			using fresh = office.synced_store({ store_id: 'board' });
			applyFrame((await within(fresh.next())).value!);
			assertEquals(localState, { count: 3, title: 'compacted' });
			assertEquals(fresh.lastCursor, latestRev);
		}
	} finally {
		tab.close();
		officeRpc.close();
	}
});
