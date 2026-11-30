import { log } from './log.ts';

export type RouteEvent<K> =
	| { kind: 'reachable'; to: K }
	| { kind: 'unreachable'; to: K }
	| { kind: 'advertise'; neighbor: K; to: K; rtt: number; path: K[] }
	| { kind: 'update'; neighbor: K; to: K; rtt: number; path: K[] }
	| { kind: 'withdraw'; neighbor: K; to: K };

type Route<K> = { rtt: number; path: K[] };

const DIRECT = Symbol('direct');
type Via<K> = K | typeof DIRECT;

type Neighbor<K> = { rtt: number; told: Map<K, Route<K>> };

export type ExportPolicy<K> = (neighbor: K, to: K, path: K[]) => boolean;

const U32_MAX = 0xffffffff;

function rank<K>(
	[via, route]: [Via<K>, Route<K>],
): [number, number, number] {
	return [via === DIRECT ? 0 : 1, route.rtt, route.path.length];
}

function better<K>(a: [Via<K>, Route<K>], b: [Via<K>, Route<K>]): boolean {
	const [x, y] = [rank(a), rank(b)];
	for (let i = 0; i < 3; i++) {
		if (x[i] !== y[i]) {
			return x[i] < y[i];
		}
	}
	return false;
}

function best<K>(
	vias: Iterable<[Via<K>, Route<K>]>,
): [Via<K>, Route<K>] | undefined {
	let found: [Via<K>, Route<K>] | undefined;
	for (const entry of vias) {
		if (found === undefined || better(entry, found)) {
			found = entry;
		}
	}
	return found;
}

function sameRoute<K>(a: Route<K>, b: Route<K>): boolean {
	return a.rtt === b.rtt && a.path.length === b.path.length &&
		a.path.every((k, i) => k === b.path[i]);
}

export class RouteSet<K> {
	#me: K;
	#neighbors = new Map<K, Neighbor<K>>();
	#routes = new Map<K, Map<Via<K>, Route<K>>>();
	#export: ExportPolicy<K>;

	constructor(me: K, exportRoute: ExportPolicy<K> = () => true) {
		this.#me = me;
		this.#export = exportRoute;
	}

	reexport(neighbor?: K): RouteEvent<K>[] {
		const out: RouteEvent<K>[] = [];
		const neighbors = neighbor === undefined
			? [...this.#neighbors.keys()]
			: [neighbor];
		const destinations = [...this.#routes.keys()];
		for (const neighbor of neighbors) {
			for (const to of destinations) {
				this.#refresh(neighbor, to, out);
			}
		}
		return out;
	}

	addNeighbor(neighbor: K, rtt: number): RouteEvent<K>[] {
		const out: RouteEvent<K>[] = [];
		if (this.#neighbors.has(neighbor)) {
			log.warn('neighbor is already added', neighbor);
			return out;
		}
		this.#neighbors.set(neighbor, { rtt, told: new Map() });
		this.#set(neighbor, DIRECT, { rtt, path: [neighbor] }, out);
		for (const to of [...this.#routes.keys()]) {
			this.#refresh(neighbor, to, out);
		}
		return out;
	}

	removeNeighbor(neighbor: K): RouteEvent<K>[] {
		const out: RouteEvent<K>[] = [];
		if (!this.#neighbors.delete(neighbor)) {
			return out;
		}
		const learned = [...this.#routes].filter(([, vias]) => vias.has(neighbor))
			.map(([to]) => to);
		for (const to of learned) {
			this.#set(to, neighbor, null, out);
		}
		this.#set(neighbor, DIRECT, null, out);
		return out;
	}

	advertised(from: K, to: K, rtt: number, path: K[]): RouteEvent<K>[] {
		return this.#learned(from, to, rtt, path, false);
	}

	updated(from: K, to: K, rtt: number, path: K[]): RouteEvent<K>[] {
		return this.#learned(from, to, rtt, path, true);
	}

	#learned(
		from: K,
		to: K,
		rtt: number,
		path: K[],
		update: boolean,
	): RouteEvent<K>[] {
		const out: RouteEvent<K>[] = [];
		const link = this.#neighbors.get(from)?.rtt;
		if (link === undefined) {
			log.debug('route advertised by non-neighbor', from, to);
			return out;
		}
		if (to === this.#me) {
			log.warn('peer advertised a route to us', from);
			return out;
		}
		const known = this.#routes.get(to)?.has(from) ?? false;
		if (!update && known) {
			log.warn('peer re-advertised a known route', from, to);
		} else if (update && !known) {
			log.warn('peer updated an unknown route', from, to);
		}
		let route: Route<K> | null;
		if (path.includes(this.#me)) {
			log.warn('peer advertised a route looping through us', from, to);
			route = null;
		} else {
			route = { rtt: Math.min(link + rtt, U32_MAX), path: [from, ...path] };
		}
		this.#set(to, from, route, out);
		return out;
	}

	withdrawn(from: K, to: K): RouteEvent<K>[] {
		const out: RouteEvent<K>[] = [];
		if (!this.#neighbors.has(from)) {
			log.debug('route withdrawn by non-neighbor', from, to);
			return out;
		}
		if (!(this.#routes.get(to)?.has(from) ?? false)) {
			log.warn('peer withdrew an unknown route', from, to);
			return out;
		}
		this.#set(to, from, null, out);
		return out;
	}

	told(neighbor: K, to: K): { rtt: number; path: K[] } | undefined {
		const route = this.#neighbors.get(neighbor)?.told.get(to);
		return route === undefined
			? undefined
			: { rtt: route.rtt, path: [...route.path] };
	}

	has(address: K): boolean {
		return this.#routes.has(address);
	}

	isNeighbor(address: K): boolean {
		return this.#neighbors.has(address);
	}

	nextHop(to: K): K | undefined {
		const vias = this.#routes.get(to);
		if (vias === undefined) {
			return undefined;
		}
		const found = best(vias);
		if (found === undefined) {
			return undefined;
		}
		return found[0] === DIRECT ? to : found[0];
	}

	rtt(to: K): number | undefined {
		const vias = this.#routes.get(to);
		return vias && best(vias)?.[1].rtt;
	}

	learnedFrom(neighbor: K, to: K): boolean {
		return this.#routes.get(to)?.has(neighbor) ?? false;
	}

	mayBeForwarderFor(forwarder: K, sender: K): boolean {
		if (forwarder === sender) {
			return true;
		}
		return this.#routes.get(sender)?.has(forwarder) ?? false;
	}

	isEmpty(): boolean {
		return this.#routes.size === 0;
	}

	#set(to: K, via: Via<K>, route: Route<K> | null, out: RouteEvent<K>[]) {
		const was = this.#routes.has(to);
		if (route !== null) {
			let vias = this.#routes.get(to);
			if (vias === undefined) {
				vias = new Map();
				this.#routes.set(to, vias);
			}
			vias.set(via, route);
		} else {
			const vias = this.#routes.get(to);
			if (vias === undefined || !vias.delete(via)) {
				return;
			}
			if (vias.size === 0) {
				this.#routes.delete(to);
			}
		}
		const now = this.#routes.has(to);
		if (!was && now) {
			out.push({ kind: 'reachable', to });
		} else if (was && !now) {
			out.push({ kind: 'unreachable', to });
		}
		for (const neighbor of [...this.#neighbors.keys()]) {
			this.#refresh(neighbor, to, out);
		}
	}

	#refresh(neighbor: K, to: K, out: RouteEvent<K>[]) {
		const state = this.#neighbors.get(neighbor);
		if (state === undefined) {
			return;
		}
		const vias = this.#routes.get(to);
		let want = vias &&
			best([...vias].filter(([, route]) => !route.path.includes(neighbor)))
				?.[1];
		if (want !== undefined && !this.#export(neighbor, to, [...want.path])) {
			want = undefined;
		}
		if (want !== undefined) {
			const told = state.told.get(to);
			state.told.set(to, { rtt: want.rtt, path: [...want.path] });
			if (told !== undefined && sameRoute(told, want)) {
				return;
			}
			out.push({
				kind: told === undefined ? 'advertise' : 'update',
				neighbor,
				to,
				rtt: want.rtt,
				path: [...want.path],
			});
		} else if (state.told.delete(to)) {
			out.push({ kind: 'withdraw', neighbor, to });
		}
	}
}
