import * as caps from './cap.ts';
import * as iterators from './iterator.ts';
import * as pipes from './pipe/mod.ts';
import * as resources from './resource.ts';

export const cap = {
	serialize: caps.serialize,
	deserialize: caps.deserialize,
	size_of: caps.size_of,
};

export const resource = {
	serialize: resources.serialize,
	read_id: resources.read_id,
	adopt: resources.adopt,
	id_size: resources.id_size,
};

export const pipe = {
	serialize: pipes.serialize,
	deserialize: pipes.deserialize,
	size_of: pipes.size_of,
};

export const iterator = {
	serialize: iterators.serialize,
	deserialize: iterators.deserialize,
	size_of: iterators.size_of,
};
