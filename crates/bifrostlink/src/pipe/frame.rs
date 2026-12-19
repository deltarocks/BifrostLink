use bytes::Bytes;

use crate::generated::{PipeFrame, pipe_frame, view};
use crate::pds;

pub(crate) fn encode(frame: &PipeFrame) -> Bytes {
	let mut output = pds::Output::new();
	pipe_frame::serialize_bytes(frame, &mut output).expect("pipe frames are encodable");
	output.into_inner().into()
}

pub(crate) fn decode(bytes: &Bytes) -> pds::LinkResult<PipeFrame> {
	crate::decode_shared(bytes, pipe_frame::deserialize)
}

pub(crate) fn is_bulk(frame: &view::PipeFrame<'_>) -> bool {
	matches!(
		frame,
		view::PipeFrame::Data(_) | view::PipeFrame::Probe(_) | view::PipeFrame::Blocked(_)
	)
}

#[cfg(test)]
mod tests {
	use bytes::Bytes;

	use super::{decode, encode};
	use crate::generated::{PipeAck, PipeData, PipeFrame};

	#[test]
	fn frames_round_trip() {
		let frames = [
			PipeFrame::Data(PipeData {
				offset: 7,
				fin: true,
				data: Bytes::from_static(b"hello"),
			}),
			PipeFrame::Data(PipeData {
				offset: 0,
				fin: false,
				data: Bytes::new(),
			}),
			PipeFrame::Probe(1 << 40),
			PipeFrame::Ack(PipeAck {
				offset: 3,
				limit: 1 << 20,
				fin: false,
				probe: Some(9),
				delay: 1234,
			}),
			PipeFrame::Stop,
			PipeFrame::Blocked(1 << 30),
			PipeFrame::Reset("boom".to_owned()),
		];
		for frame in frames {
			assert_eq!(decode(&encode(&frame)).unwrap(), frame);
		}
	}

	#[test]
	fn decoded_data_shares_the_frame_buffer() {
		let encoded = encode(&PipeFrame::Data(PipeData {
			offset: 1,
			fin: false,
			data: Bytes::from_static(b"payload"),
		}));
		let PipeFrame::Data(data) = decode(&encoded).unwrap() else {
			panic!("data frame");
		};
		let range = encoded.as_ptr_range();
		assert!(range.contains(&data.data.as_ptr()));
	}
}
