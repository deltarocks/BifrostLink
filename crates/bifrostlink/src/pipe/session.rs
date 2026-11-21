use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};

pub(crate) type CarrierId = u32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Frame {
	Data {
		offset: u64,
		fin: bool,
		data: Bytes,
	},
	Probe {
		offset: u64,
	},
	Ack {
		offset: u64,
		limit: u64,
		fin: bool,
		probe: Option<u64>,
	},
	Stop,
	Reset {
		error: String,
	},
	Blocked {
		limit: u64,
	},
}

#[derive(Debug, Clone)]
pub(crate) struct SessionConfig {
	pub(crate) window: u64,
	pub(crate) max_window: u64,
	pub(crate) max_frame: usize,
	pub(crate) rto: Duration,
	pub(crate) max_rto: Duration,
	pub(crate) grace: Duration,
	pub(crate) ack_delay: Duration,
}

impl Default for SessionConfig {
	fn default() -> Self {
		Self {
			window: 1 << 20,
			max_window: 16 << 20,
			max_frame: 64 << 10,
			rto: Duration::from_secs(1),
			max_rto: Duration::from_secs(30),
			grace: Duration::from_secs(60),
			ack_delay: Duration::from_millis(20),
		}
	}
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Read {
	Data(usize),
	Eof,
	Blocked,
	Failed(String),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Write {
	Wrote(usize),
	Blocked,
	Stopped,
	Failed(String),
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Events {
	pub(crate) readable: bool,
	pub(crate) writable: bool,
	pub(crate) closed: bool,
}

struct Carrier {
	id: CarrierId,
	rank: u8,
	usable: bool,
}

pub(crate) struct Session {
	cfg: SessionConfig,
	carriers: Vec<Carrier>,
	no_carrier_since: Option<Instant>,
	failed: Option<String>,
	reset_out: Option<String>,
	events: Events,
	closed: bool,

	send_buf: BytesMut,
	acked: u64,
	next: u64,
	max_sent: u64,
	retransmitted: u64,
	peer_limit: u64,
	blocked_at: Option<u64>,
	write_refused: bool,
	fin_queued: bool,
	fin_sent: bool,
	fin_acked: bool,
	stopped: bool,
	in_flight: BTreeSet<CarrierId>,
	last_data_carrier: Option<CarrierId>,
	waiting_since: Option<Instant>,
	rto: Duration,
	probe_wanted: bool,
	probe_pending: Option<u64>,

	recv_next: u64,
	recv_window: u64,
	blocked_seen: Option<(u64, Instant)>,
	consumed: u64,
	read_buf: VecDeque<Bytes>,
	reassembly: BTreeMap<u64, Bytes>,
	peer_fin: Option<u64>,
	eof_read: bool,
	abandoned: bool,
	stop_needed: bool,
	stop_sent: bool,
	ack_needed: bool,
	ack_deadline: Option<Instant>,
	acked_offset: u64,
	acked_limit: u64,
	fin_ack_sent: bool,
	probe_answer: Option<u64>,
}

impl Session {
	pub(crate) fn new(cfg: SessionConfig, now: Instant) -> Self {
		Self {
			carriers: Vec::new(),
			no_carrier_since: Some(now),
			failed: None,
			reset_out: None,
			events: Events::default(),
			closed: false,

			send_buf: BytesMut::new(),
			acked: 0,
			next: 0,
			max_sent: 0,
			retransmitted: 0,
			peer_limit: cfg.window,
			blocked_at: None,
			write_refused: false,
			fin_queued: false,
			fin_sent: false,
			fin_acked: false,
			stopped: false,
			in_flight: BTreeSet::new(),
			last_data_carrier: None,
			waiting_since: None,
			rto: cfg.rto,
			probe_wanted: false,
			probe_pending: None,

			recv_next: 0,
			recv_window: cfg.window,
			blocked_seen: None,
			consumed: 0,
			read_buf: VecDeque::new(),
			reassembly: BTreeMap::new(),
			peer_fin: None,
			eof_read: false,
			abandoned: false,
			stop_needed: false,
			stop_sent: false,
			ack_needed: false,
			ack_deadline: None,
			acked_offset: 0,
			acked_limit: cfg.window,
			fin_ack_sent: false,
			probe_answer: None,
			cfg,
		}
	}

	pub(crate) fn is_closed(&self) -> bool {
		self.closed
	}

	pub(crate) fn failure(&self) -> Option<&str> {
		self.failed.as_deref()
	}

	#[cfg(test)]
	pub(crate) fn retransmitted(&self) -> u64 {
		self.retransmitted
	}

	fn written(&self) -> u64 {
		self.acked + self.send_buf.len() as u64
	}

	pub(crate) fn write(&mut self, data: &[u8]) -> Write {
		if let Some(error) = &self.failed {
			return Write::Failed(error.clone());
		}
		if self.stopped {
			return Write::Stopped;
		}
		if self.fin_queued {
			return Write::Failed("write after finish".to_owned());
		}
		let capacity = self
			.cfg
			.window
			.max(self.peer_limit - self.acked)
			.min(self.cfg.max_window);
		let space = (capacity as usize).saturating_sub(self.send_buf.len());
		let n = space.min(data.len());
		if n == 0 && !data.is_empty() {
			self.write_refused = true;
			return Write::Blocked;
		}
		self.send_buf.extend_from_slice(&data[..n]);
		Write::Wrote(n)
	}

	pub(crate) fn hello(&mut self) {
		self.ack_needed = true;
	}

	pub(crate) fn finish(&mut self) {
		if self.failed.is_none() && !self.stopped {
			self.fin_queued = true;
		}
	}

	pub(crate) fn abandon_read(&mut self) {
		if self.abandoned || self.failed.is_some() {
			return;
		}
		self.abandoned = true;
		let unread: usize = self.read_buf.drain(..).map(|b| b.len()).sum();
		self.consumed += unread as u64;
		if self.peer_fin == Some(self.recv_next) {
			self.eof_read = true;
			self.ack_needed |= !self.fin_ack_sent;
		} else if !self.eof_read {
			self.stop_needed = true;
		}
		self.check_closed();
	}

	pub(crate) fn close(&mut self) {
		self.finish();
		self.abandon_read();
	}

	pub(crate) fn reset(&mut self, error: String) {
		if self.failed.is_some() {
			return;
		}
		self.reset_out = Some(error.clone());
		self.fail(error);
	}

	pub(crate) fn read(&mut self, buf: &mut [u8], now: Instant) -> Read {
		if let Some(error) = &self.failed {
			return Read::Failed(error.clone());
		}
		if self.abandoned {
			return Read::Failed("reading was abandoned".to_owned());
		}
		let mut n = 0;
		while n < buf.len() {
			let Some(front) = self.read_buf.front_mut() else {
				break;
			};
			let take = front.len().min(buf.len() - n);
			buf[n..n + take].copy_from_slice(&front[..take]);
			front.advance(take);
			if front.is_empty() {
				self.read_buf.pop_front();
			}
			n += take;
		}
		if n > 0 {
			self.consumed += n as u64;
			self.drained(now);
			if self.consumed + self.recv_window - self.acked_limit >= self.recv_window / 4 {
				self.ack_needed = true;
			}
			return Read::Data(n);
		}
		if self.peer_fin == Some(self.recv_next) {
			self.eof_read = true;
			self.check_closed();
			return Read::Eof;
		}
		Read::Blocked
	}

	pub(crate) fn carrier_up(&mut self, id: CarrierId, rank: u8) {
		match self.carriers.iter_mut().find(|c| c.id == id) {
			Some(c) => {
				c.rank = rank;
				c.usable = true;
			}
			None => self.carriers.push(Carrier {
				id,
				rank,
				usable: true,
			}),
		}
		self.no_carrier_since = None;
	}

	fn track_grace(&mut self, now: Instant) {
		if self.carriers.iter().any(|c| c.usable) {
			self.no_carrier_since = None;
		} else if self.no_carrier_since.is_none() {
			self.no_carrier_since = Some(now);
		}
	}

	pub(crate) fn carrier_usable(&mut self, id: CarrierId, usable: bool, now: Instant) {
		let Some(c) = self.carriers.iter_mut().find(|c| c.id == id) else {
			return;
		};
		let was = c.usable;
		c.usable = usable;
		if was && !usable && self.in_flight.contains(&id) {
			self.rewind();
		}
		self.track_grace(now);
	}

	pub(crate) fn carrier_down(&mut self, id: CarrierId, now: Instant) {
		self.carriers.retain(|c| c.id != id);
		if self.in_flight.contains(&id) {
			self.rewind();
		}
		self.track_grace(now);
	}

	fn usable(&self, id: CarrierId) -> bool {
		self.carriers.iter().any(|c| c.id == id && c.usable)
	}

	fn best(&self, writable: &dyn Fn(CarrierId) -> bool) -> Option<CarrierId> {
		self.carriers
			.iter()
			.filter(|c| c.usable && writable(c.id))
			.min_by_key(|c| (c.rank, c.id))
			.map(|c| c.id)
	}

	fn rewind(&mut self) {
		self.next = self.acked;
		if !self.fin_acked {
			self.fin_sent = false;
		}
		self.in_flight.clear();
		self.probe_pending = None;
	}

	fn waiting(&self) -> bool {
		self.failed.is_none()
			&& !self.stopped
			&& (self.acked < self.written() || (self.fin_queued && !self.fin_acked))
	}

	fn start_waiting(&mut self, now: Instant) {
		if self.waiting_since.is_none() && self.waiting() {
			self.waiting_since = Some(now);
		}
	}

	fn progress(&mut self, now: Instant) {
		self.rto = self.cfg.rto;
		self.probe_wanted = false;
		self.waiting_since = self.waiting().then_some(now);
	}

	fn fail(&mut self, error: String) {
		self.failed = Some(error);
		self.closed = true;
		self.events = Events {
			readable: true,
			writable: true,
			closed: true,
		};
	}

	fn protocol_error(&mut self, error: &str) {
		self.reset(error.to_owned());
	}

	fn check_closed(&mut self) {
		if self.closed {
			return;
		}
		let send_done = self.stopped || (self.fin_queued && self.fin_acked);
		let recv_done = (self.abandoned && (self.stop_sent || self.eof_read) && !self.stop_needed)
			|| (self.eof_read && self.fin_ack_sent);
		let owes_ack =
			self.ack_needed || self.ack_deadline.is_some() || self.probe_answer.is_some();
		if send_done && recv_done && !owes_ack {
			self.closed = true;
			self.events.closed = true;
		}
	}

	pub(crate) fn take_events(&mut self) -> Events {
		std::mem::take(&mut self.events)
	}

	pub(crate) fn handle(&mut self, frame: Frame, now: Instant) {
		if self.failed.is_some() {
			return;
		}
		match frame {
			Frame::Data { offset, fin, data } => self.on_data(offset, fin, data, now),
			Frame::Probe { offset } => {
				self.probe_answer = Some(offset);
			}
			Frame::Ack {
				offset,
				limit,
				fin,
				probe,
			} => self.on_ack(offset, limit, fin, probe, now),
			Frame::Stop => self.on_stop(),
			Frame::Blocked { limit } => self.on_blocked(limit, now),
			Frame::Reset { error } => {
				self.fail(error);
				return;
			}
		}
		self.check_closed();
	}

	fn accept(&mut self, data: Bytes) {
		self.recv_next += data.len() as u64;
		if self.abandoned {
			self.consumed += data.len() as u64;
		} else if !data.is_empty() {
			self.read_buf.push_back(data);
			self.events.readable = true;
		}
	}

	fn on_data(&mut self, offset: u64, fin: bool, data: Bytes, now: Instant) {
		let end = offset + data.len() as u64;
		if fin {
			match self.peer_fin {
				Some(size) if size != end => return self.protocol_error("conflicting final size"),
				_ => self.peer_fin = Some(end),
			}
			self.ack_needed = true;
		}
		if self.peer_fin.is_some_and(|size| end > size) {
			return self.protocol_error("data beyond the final size");
		}
		if end > self.consumed + self.recv_window {
			return self.protocol_error("data beyond the flow control limit");
		}
		if end <= self.recv_next {
			self.ack_needed = true;
		} else if offset > self.recv_next {
			let keep = self
				.reassembly
				.get(&offset)
				.is_none_or(|held| held.len() < data.len());
			if keep {
				self.reassembly.insert(offset, data);
			}
			self.ack_needed = true;
		} else {
			self.accept(data.slice((self.recv_next - offset) as usize..));
			while let Some((&start, _)) = self.reassembly.first_key_value() {
				if start > self.recv_next {
					break;
				}
				let (start, held) = self.reassembly.pop_first().expect("non-empty");
				let held_end = start + held.len() as u64;
				if held_end > self.recv_next {
					self.accept(held.slice((self.recv_next - start) as usize..));
				}
			}
			if self.recv_next - self.acked_offset >= self.recv_window / 4 {
				self.ack_needed = true;
			} else if self.ack_deadline.is_none() {
				self.ack_deadline = Some(now + self.cfg.ack_delay);
			}
		}
		if self.peer_fin == Some(self.recv_next) {
			self.events.readable = true;
			if self.abandoned {
				self.eof_read = true;
				self.stop_needed = false;
			}
		}
	}

	fn on_ack(&mut self, offset: u64, limit: u64, fin: bool, probe: Option<u64>, now: Instant) {
		let written = self.written();
		if offset > written {
			return self.protocol_error("ack beyond the written data");
		}
		let mut progressed = false;
		if offset > self.acked {
			self.send_buf.advance((offset - self.acked) as usize);
			self.acked = offset;
			self.next = self.next.max(offset);
			self.events.writable = true;
			self.write_refused = false;
			progressed = true;
		}
		if limit > self.peer_limit {
			self.peer_limit = limit;
			progressed = true;
		}
		if fin && self.fin_queued && offset == written && !self.fin_acked {
			self.fin_acked = true;
			progressed = true;
		}
		if let Some(answered) = probe {
			if self.probe_pending == Some(answered) {
				self.probe_pending = None;
				if offset < answered {
					self.rewind();
				}
			}
		}
		if self.acked == self.next && (!self.fin_sent || self.fin_acked) {
			self.in_flight.clear();
		}
		if progressed {
			self.progress(now);
		}
	}

	fn on_blocked(&mut self, limit: u64, now: Instant) {
		if self.abandoned || self.recv_window >= self.cfg.max_window {
			return;
		}
		self.blocked_seen = Some((limit, now));
		self.drained(now);
	}

	fn drained(&mut self, now: Instant) {
		let Some((limit, seen)) = self.blocked_seen else {
			return;
		};
		if self.consumed < limit {
			return;
		}
		self.blocked_seen = None;
		if now <= seen + self.cfg.ack_delay {
			self.recv_window = (self.recv_window * 2).min(self.cfg.max_window);
			self.ack_needed = true;
		}
	}

	fn on_stop(&mut self) {
		if self.stopped {
			return;
		}
		self.stopped = true;
		let written = self.written();
		self.send_buf.clear();
		self.acked = written;
		self.next = written;
		self.in_flight.clear();
		self.probe_wanted = false;
		self.probe_pending = None;
		self.waiting_since = None;
		self.events.writable = true;
	}

	fn make_ack(&mut self) -> Frame {
		let limit = self.consumed + self.recv_window;
		let fin = self.peer_fin == Some(self.recv_next);
		let frame = Frame::Ack {
			offset: self.recv_next,
			limit,
			fin,
			probe: self.probe_answer.take(),
		};
		self.ack_needed = false;
		self.ack_deadline = None;
		self.acked_offset = self.recv_next;
		self.acked_limit = limit;
		if fin {
			self.fin_ack_sent = true;
		}
		self.check_closed();
		frame
	}

	fn note_sent(&mut self, carrier: CarrierId, offset: u64, len: u64, now: Instant) {
		self.in_flight.insert(carrier);
		self.last_data_carrier = Some(carrier);
		if self.waiting_since.is_none() {
			self.waiting_since = Some(now);
		}
		let end = offset + len;
		if offset < self.max_sent {
			self.retransmitted += end.min(self.max_sent) - offset;
		}
		self.max_sent = self.max_sent.max(end);
	}

	pub(crate) fn poll_transmit(
		&mut self,
		now: Instant,
		writable: &dyn Fn(CarrierId) -> bool,
	) -> Option<(CarrierId, Frame)> {
		self.start_waiting(now);
		let best = self.best(writable)?;
		if let Some(error) = self.reset_out.take() {
			return Some((best, Frame::Reset { error }));
		}
		if self.failed.is_some() {
			return None;
		}
		if self.stop_needed {
			self.stop_needed = false;
			self.stop_sent = true;
			self.check_closed();
			return Some((best, Frame::Stop));
		}
		if self.ack_needed
			|| self.probe_answer.is_some()
			|| self.ack_deadline.is_some_and(|deadline| deadline <= now)
		{
			return Some((best, self.make_ack()));
		}
		if self.probe_wanted {
			self.probe_wanted = false;
			let carrier = self
				.last_data_carrier
				.filter(|&c| self.usable(c) && writable(c))
				.unwrap_or(best);
			self.probe_pending = Some(self.next);
			return Some((carrier, Frame::Probe { offset: self.next }));
		}
		if self.stopped {
			return None;
		}
		let written = self.written();
		let limit = self.peer_limit.min(written);
		if self.next < limit {
			let start = (self.next - self.acked) as usize;
			let len = ((limit - self.next) as usize).min(self.cfg.max_frame);
			let data = Bytes::copy_from_slice(&self.send_buf[start..start + len]);
			let offset = self.next;
			self.next += len as u64;
			let fin = self.fin_queued && self.next == written;
			if fin {
				self.fin_sent = true;
			}
			self.note_sent(best, offset, len as u64, now);
			return Some((best, Frame::Data { offset, fin, data }));
		}
		if (self.next < written || self.write_refused)
			&& self.next >= self.peer_limit
			&& self.blocked_at != Some(self.peer_limit)
		{
			self.blocked_at = Some(self.peer_limit);
			let carrier = self
				.last_data_carrier
				.filter(|&c| self.usable(c) && writable(c))
				.unwrap_or(best);
			return Some((
				carrier,
				Frame::Blocked {
					limit: self.peer_limit,
				},
			));
		}
		if self.fin_queued && !self.fin_sent && self.next == written {
			self.fin_sent = true;
			self.note_sent(best, written, 0, now);
			return Some((
				best,
				Frame::Data {
					offset: written,
					fin: true,
					data: Bytes::new(),
				},
			));
		}
		None
	}

	pub(crate) fn poll_timeout(&self) -> Option<Instant> {
		if self.failed.is_some() {
			return None;
		}
		let grace = self.no_carrier_since.map(|since| since + self.cfg.grace);
		let probe = self
			.waiting_since
			.filter(|_| self.waiting() && !self.probe_wanted)
			.map(|since| since + self.rto);
		[grace, self.ack_deadline, probe]
			.into_iter()
			.flatten()
			.min()
	}

	pub(crate) fn handle_timeout(&mut self, now: Instant) {
		if self.failed.is_some() {
			return;
		}
		if let Some(since) = self.no_carrier_since {
			if now >= since + self.cfg.grace {
				self.fail(format!("no transport for {:?}", self.cfg.grace));
				return;
			}
		}
		if self.ack_deadline.is_some_and(|deadline| deadline <= now) {
			self.ack_deadline = None;
			self.ack_needed = true;
		}
		self.start_waiting(now);
		if let Some(since) = self.waiting_since {
			if self.waiting() && !self.probe_wanted && now >= since + self.rto {
				self.probe_wanted = true;
				self.rto = (self.rto * 2).min(self.cfg.max_rto);
				self.waiting_since = Some(now);
			}
		}
	}
}

#[cfg(test)]
mod tests;
