import { errors } from '@deltarocks/pds-bytes-runtime';
import type { Input, Output } from '@deltarocks/pds-bytes-runtime';

export {
	pds_bool,
	pds_u16be,
	pds_u32be,
	pds_u8,
	pds_void,
} from '@deltarocks/pds-bytes-runtime';
import {
	readVarint,
	varintSize,
	writeVarint,
} from '@deltarocks/pds-bytes-runtime/protobuf';
export {
	pds_bytes,
	pds_bytes as pds_restBuffer,
	pds_string,
	pds_uint32,
	pds_uint64 as pds_varu64,
} from '@deltarocks/pds-bytes-runtime/protobuf';

export const pds_varu53 = {
	serialize(value: number, output: Output): void {
		if (!Number.isSafeInteger(value) || value < 0) {
			throw new errors.IntegerOverflow.Error();
		}
		writeVarint(output, BigInt(value));
	},
	deserialize(input: Input): number {
		const value = readVarint(input);
		if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
			throw new errors.IntegerOverflow.Error();
		}
		return Number(value);
	},
	size_of(value: number): number {
		return varintSize(BigInt(value));
	},
};

export const pds_varu32 = {
	serialize(value: number, output: Output): void {
		let v = value >>> 0;
		while (v >= 0x80) {
			output.write_byte((v & 0x7f) | 0x80);
			v >>>= 7;
		}
		output.write_byte(v);
	},
	deserialize(input: Input): number {
		let b = input.read();
		if (b < 0x80) {
			return b;
		}
		let out = b & 0x7f;
		b = input.read();
		out |= (b & 0x7f) << 7;
		if (b < 0x80) {
			return out >>> 0;
		}
		b = input.read();
		out |= (b & 0x7f) << 14;
		if (b < 0x80) {
			return out >>> 0;
		}
		b = input.read();
		out |= (b & 0x7f) << 21;
		if (b < 0x80) {
			return out >>> 0;
		}
		b = input.read();
		if (b >= 0x10) {
			throw new errors.IntegerOverflow.Error();
		}
		return (out | (b << 28)) >>> 0;
	},
	size_of(value: number): number {
		const v = value >>> 0;
		if (v < (1 << 7)) {
			return 1;
		}
		if (v < (1 << 14)) {
			return 2;
		}
		if (v < (1 << 21)) {
			return 3;
		}
		if (v < (1 << 28)) {
			return 4;
		}
		return 5;
	},
};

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
