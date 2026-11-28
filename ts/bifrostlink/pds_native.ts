import type { Input, Output } from '@deltarocks/pds-bytes-runtime';

export {
	pds_bool,
	pds_u16,
	pds_u32,
	pds_u8,
	pds_void,
} from '@deltarocks/pds-bytes-runtime';
export {
	pds_bytes as pds_restBuffer,
	pds_uint64 as pds_varint,
} from '@deltarocks/pds-bytes-runtime/protobuf';

export type AddressIndex = { index: number; at: number };

export const pds_addressIndex = {
	serialize(v: AddressIndex, output: Output): void {
		output.write([v.index >> 8, v.index & 0xff]);
	},
	deserialize(input: Input): AddressIndex {
		const at = input.offset;
		const bytes = input.read_bytes(2);
		return { index: bytes[0] << 8 | bytes[1], at };
	},
	size_of(_v: AddressIndex): number {
		return 2;
	},
};
