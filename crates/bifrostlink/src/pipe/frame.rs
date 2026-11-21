use bytes::Bytes;

use super::session::Frame;
use crate::decode_body;
use crate::generated::{PipeAck, view};
use crate::pds;

pub(crate) fn to_view(frame: &Frame) -> view::PipeFrame<'_> {
	match frame {
		Frame::Data { offset, fin, data } => view::PipeFrame::Data(view::PipeData {
			offset: *offset,
			fin: *fin,
			data,
		}),
		Frame::Probe { offset } => view::PipeFrame::Probe(*offset),
		Frame::Ack {
			offset,
			limit,
			fin,
			probe,
			delay,
		} => view::PipeFrame::Ack(PipeAck {
			offset: *offset,
			limit: *limit,
			fin: *fin,
			probe: *probe,
			delay: *delay,
		}),
		Frame::Stop => view::PipeFrame::Stop,
		Frame::Reset { error } => view::PipeFrame::Reset(error),
		Frame::Blocked { limit } => view::PipeFrame::Blocked(*limit),
	}
}

pub(crate) fn from_view(frame: view::PipeFrame<'_>, owner: &Bytes) -> Frame {
	match frame {
		view::PipeFrame::Data(data) => Frame::Data {
			offset: data.offset,
			fin: data.fin,
			data: owner.slice_ref(data.data),
		},
		view::PipeFrame::Probe(offset) => Frame::Probe { offset },
		view::PipeFrame::Ack(ack) => Frame::Ack {
			offset: ack.offset,
			limit: ack.limit,
			fin: ack.fin,
			probe: ack.probe,
			delay: ack.delay,
		},
		view::PipeFrame::Stop => Frame::Stop,
		view::PipeFrame::Reset(error) => Frame::Reset {
			error: error.to_owned(),
		},
		view::PipeFrame::Blocked(limit) => Frame::Blocked { limit },
	}
}

pub(crate) fn encode(frame: &Frame) -> Bytes {
	let mut output = pds::Output::new();
	view::pipe_frame::serialize(&to_view(frame), &mut output).expect("pipe frames are encodable");
	output.into_inner().into()
}

pub(crate) fn decode(bytes: &Bytes) -> pds::Result<Frame> {
	decode_body(bytes, |input| view::pipe_frame::deserialize(input)).map(|f| from_view(f, bytes))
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
	use crate::pipe::session::Frame;

	#[test]
	fn frames_round_trip() {
		let frames = [
			Frame::Data {
				offset: 7,
				fin: true,
				data: Bytes::from_static(b"hello"),
			},
			Frame::Data {
				offset: 0,
				fin: false,
				data: Bytes::new(),
			},
			Frame::Probe { offset: 1 << 40 },
			Frame::Ack {
				offset: 3,
				limit: 1 << 20,
				fin: false,
				probe: Some(9),
				delay: 1234,
			},
			Frame::Stop,
			Frame::Blocked { limit: 1 << 30 },
			Frame::Reset {
				error: "boom".to_owned(),
			},
		];
		for frame in frames {
			assert_eq!(decode(&encode(&frame)).unwrap(), frame);
		}
	}
}
