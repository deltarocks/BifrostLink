import * as caps from './cap.ts';
import * as pipes from './pipe/mod.ts';
import * as resources from './resource.ts';
import * as streams from './stream_cap.ts';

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

export const pipeReader = {
	serialize: pipes.serializeReader,
	deserialize: pipes.deserializeReader,
	size_of: pipes.sizeOfReader,
};

export const pipeWriter = {
	serialize: pipes.serializeWriter,
	deserialize: pipes.deserializeWriter,
	size_of: pipes.sizeOfWriter,
};

export const stream = {
	serialize: streams.serialize,
	deserialize: streams.deserialize,
	size_of: streams.size_of,
};
