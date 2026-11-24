import * as pipes from './pipe/mod.ts';
import * as resources from './resource.ts';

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
