use std::time::{Duration, Instant};

use super::{CarrierId, Events, Frame, Read, Session, SessionConfig, Write};

struct Rng(u64);

impl Rng {
	fn new(seed: u64) -> Self {
		Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
	}
	fn next(&mut self) -> u64 {
		let mut x = self.0;
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		self.0 = x;
		x
	}
	fn below(&mut self, n: u64) -> u64 {
		if n == 0 {
			0
		} else {
			self.next() % n
		}
	}
	fn chance(&mut self, permille: u64) -> bool {
		self.below(1000) < permille
	}
	fn bytes(&mut self, n: usize) -> Vec<u8> {
		(0..n).map(|_| self.next() as u8).collect()
	}
}

#[derive(Clone)]
struct Impair {
	drop: u64,
	dup: u64,
	reorder: bool,
	delay_ms: u64,
	jitter_ms: u64,
	bytes_per_ms: Option<usize>,
	capacity: usize,
}

impl Default for Impair {
	fn default() -> Self {
		Self {
			drop: 0,
			dup: 0,
			reorder: false,
			delay_ms: 1,
			jitter_ms: 0,
			bytes_per_ms: None,
			capacity: 256 << 10,
		}
	}
}

fn frame_size(frame: &Frame) -> usize {
	match frame {
		Frame::Data { data, .. } => data.len() + 16,
		_ => 16,
	}
}

#[derive(Default)]
struct Lane {
	queue: Vec<(Instant, u64, Frame)>,
	busy_until: Option<Instant>,
	queued: usize,
	seq: u64,
	drop_next_data: bool,
}

struct Link {
	id: CarrierId,
	rank: u8,
	up: bool,
	impair: Impair,
	lanes: [Lane; 2],
}

impl Link {
	fn push(&mut self, lane: usize, frame: Frame, now: Instant, rng: &mut Rng) {
		let impair = &self.impair;
		let lane = &mut self.lanes[lane];
		if matches!(frame, Frame::Data { .. }) && lane.drop_next_data {
			lane.drop_next_data = false;
			return;
		}
		if rng.chance(impair.drop) {
			return;
		}
		let copies = if rng.chance(impair.dup) { 2 } else { 1 };
		for _ in 0..copies {
			let size = frame_size(&frame);
			let start = lane.busy_until.map_or(now, |busy| busy.max(now));
			let transmit = impair.bytes_per_ms.map_or(Duration::ZERO, |rate| {
				Duration::from_micros((size * 1000 / rate) as u64)
			});
			let busy = start + transmit;
			lane.busy_until = Some(busy);
			let jitter = rng.below(impair.jitter_ms + 1);
			let at = busy + Duration::from_millis(impair.delay_ms + jitter);
			lane.queued += size;
			lane.seq += 1;
			lane.queue.push((at, lane.seq, frame.clone()));
		}
	}

	fn pop(&mut self, lane: usize, now: Instant, rng: &mut Rng) -> Option<Frame> {
		let reorder = self.impair.reorder;
		let lane = &mut self.lanes[lane];
		let ready: Vec<usize> = (0..lane.queue.len())
			.filter(|&i| lane.queue[i].0 <= now)
			.collect();
		if ready.is_empty() {
			return None;
		}
		let pick = if reorder {
			ready[rng.below(ready.len() as u64) as usize]
		} else {
			*ready
				.iter()
				.min_by_key(|&&i| (lane.queue[i].0, lane.queue[i].1))
				.expect("non-empty")
		};
		let (_, _, frame) = lane.queue.remove(pick);
		lane.queued -= frame_size(&frame);
		Some(frame)
	}
}

struct End {
	s: Session,
	out: Vec<u8>,
	sent: usize,
	chunk: usize,
	finish: bool,
	finished: bool,
	close_after_finish: bool,
	close_on_eof: bool,
	read: bool,
	read_every: u64,
	read_chunk: usize,
	got: Vec<u8>,
	eof: bool,
	stopped: bool,
	seen: Events,
}

impl End {
	fn new(cfg: SessionConfig, now: Instant, out: Vec<u8>) -> Self {
		Self {
			s: Session::new(cfg, now),
			out,
			sent: 0,
			chunk: 7 << 10,
			finish: true,
			finished: false,
			close_after_finish: false,
			close_on_eof: false,
			read: true,
			read_every: 1,
			read_chunk: usize::MAX,
			got: Vec::new(),
			eof: false,
			stopped: false,
			seen: Events::default(),
		}
	}

	fn app(&mut self, step: u64, now: Instant) {
		while self.sent < self.out.len() && !self.stopped {
			let end = (self.sent + self.chunk).min(self.out.len());
			match self.s.write(&self.out[self.sent..end]) {
				Write::Wrote(n) => self.sent += n,
				Write::Blocked => break,
				Write::Stopped => self.stopped = true,
				Write::Failed(_) => break,
			}
		}
		if (self.sent == self.out.len() || self.stopped) && self.finish && !self.finished {
			self.finished = true;
			self.s.finish();
			if self.close_after_finish {
				self.s.close();
			}
		}
		if self.read && !self.eof && step % self.read_every == 0 {
			let mut buf = [0u8; 5000];
			let mut budget = self.read_chunk;
			while budget > 0 {
				let take = budget.min(buf.len());
				match self.s.read(&mut buf[..take], now) {
					Read::Data(n) => {
						budget -= n;
						self.got.extend_from_slice(&buf[..n]);
					}
					Read::Eof => {
						self.eof = true;
						if self.close_on_eof {
							self.s.close();
						}
						break;
					}
					Read::Blocked | Read::Failed(_) => break,
				}
			}
		}
	}
}

struct Net {
	seed: u64,
	start: Instant,
	now: Instant,
	step: u64,
	rng: Rng,
	max_window: u64,
	ends: [End; 2],
	links: Vec<Link>,
}

impl Net {
	fn new(cfg: SessionConfig, seed: u64, a: Vec<u8>, b: Vec<u8>) -> Self {
		let now = Instant::now();
		Self {
			seed,
			start: now,
			now,
			step: 0,
			rng: Rng::new(seed),
			max_window: cfg.max_window,
			ends: [End::new(cfg.clone(), now, a), End::new(cfg, now, b)],
			links: Vec::new(),
		}
	}

	fn add_link(&mut self, id: CarrierId, rank: u8, impair: Impair) {
		self.links.push(Link {
			id,
			rank,
			up: true,
			impair,
			lanes: [Lane::default(), Lane::default()],
		});
		for end in &mut self.ends {
			end.s.carrier_up(id, rank);
		}
	}

	fn link(&mut self, id: CarrierId) -> &mut Link {
		self.links.iter_mut().find(|l| l.id == id).expect("link")
	}

	fn down(&mut self, id: CarrierId) {
		let now = self.now;
		let link = self.link(id);
		link.up = false;
		link.lanes = [Lane::default(), Lane::default()];
		for end in &mut self.ends {
			end.s.carrier_down(id, now);
		}
	}

	fn up(&mut self, id: CarrierId) {
		let link = self.link(id);
		link.up = true;
		let rank = link.rank;
		for end in &mut self.ends {
			end.s.carrier_up(id, rank);
		}
	}

	fn usable(&mut self, id: CarrierId, usable: bool) {
		let now = self.now;
		for end in &mut self.ends {
			end.s.carrier_usable(id, usable, now);
		}
	}

	fn tick(&mut self) {
		self.step += 1;
		self.now += Duration::from_millis(1);
		let (now, step) = (self.now, self.step);
		for end in &mut self.ends {
			if end.s.poll_timeout().is_some_and(|t| t <= now) {
				end.s.handle_timeout(now);
			}
			end.app(step, now);
		}
		for side in 0..2 {
			for _ in 0..10_000 {
				let links = &self.links;
				let writable = |c: CarrierId| {
					links
						.iter()
						.any(|l| l.id == c && l.up && l.lanes[side].queued < l.impair.capacity)
				};
				let Some((carrier, frame)) = self.ends[side].s.poll_transmit(now, &writable) else {
					break;
				};
				let link = self
					.links
					.iter_mut()
					.find(|l| l.id == carrier)
					.expect("link");
				assert!(link.up, "sent on a carrier that is down");
				link.push(side, frame, now, &mut self.rng);
			}
		}
		for l in 0..self.links.len() {
			for side in 0..2 {
				while let Some(frame) = self.links[l].pop(side, now, &mut self.rng) {
					let receiver = &mut self.ends[1 - side].s;
					if let Frame::Data { offset, data, .. } = &frame {
						assert!(
							offset + data.len() as u64 <= receiver.consumed + receiver.recv_window,
							"flow control limit exceeded"
						);
					}
					receiver.handle(frame, now);
					assert!(
						receiver.recv_window <= self.max_window,
						"window grew past its cap"
					);
				}
			}
		}
	}

	fn collect_events(&mut self) {
		for end in &mut self.ends {
			let events = end.s.take_events();
			end.seen.readable |= events.readable;
			end.seen.writable |= events.writable;
			end.seen.closed |= events.closed;
		}
	}

	fn settled(&self) -> bool {
		self.ends.iter().all(|e| e.s.is_closed())
	}

	fn run(&mut self, max_steps: u64, mut events: impl FnMut(&mut Net)) {
		while !self.settled() {
			assert!(
				self.step < max_steps,
				"seed {}: not settled after {max_steps} steps: a closed={} failure={:?} sent={}/{} got={} eof={}, b closed={} failure={:?} sent={}/{} got={} eof={}",
				self.seed,
				self.ends[0].s.is_closed(),
				self.ends[0].s.failure(),
				self.ends[0].sent,
				self.ends[0].out.len(),
				self.ends[0].got.len(),
				self.ends[0].eof,
				self.ends[1].s.is_closed(),
				self.ends[1].s.failure(),
				self.ends[1].sent,
				self.ends[1].out.len(),
				self.ends[1].got.len(),
				self.ends[1].eof,
			);
			events(self);
			self.tick();
			self.collect_events();
		}
	}

	fn elapsed(&self) -> Duration {
		self.now - self.start
	}

	fn assert_delivered(&self) {
		for end in &self.ends {
			assert_eq!(end.s.failure(), None);
			assert!(end.s.is_closed());
		}
		assert!(self.ends[0].eof && self.ends[1].eof, "both ends read EOF");
		assert!(self.ends[1].got == self.ends[0].out, "a to b is byte-exact");
		assert!(self.ends[0].got == self.ends[1].out, "b to a is byte-exact");
	}
}

fn cfg() -> SessionConfig {
	SessionConfig {
		window: 64 << 10,
		max_window: 256 << 10,
		max_frame: 4 << 10,
		rto: Duration::from_millis(200),
		max_rto: Duration::from_secs(3),
		grace: Duration::from_secs(5),
		ack_delay: Duration::from_millis(5),
	}
}

fn payloads(seed: u64, a: usize, b: usize) -> (Vec<u8>, Vec<u8>) {
	let mut rng = Rng::new(seed ^ 0xfeed);
	(rng.bytes(a), rng.bytes(b))
}

#[test]
fn clean_transfer_retransmits_nothing() {
	let (a, b) = payloads(1, 300 << 10, 100 << 10);
	let mut net = Net::new(cfg(), 1, a, b);
	net.add_link(1, 128, Impair::default());
	net.run(100_000, |_| {});
	net.assert_delivered();
	assert_eq!(net.ends[0].s.retransmitted(), 0);
	assert_eq!(net.ends[1].s.retransmitted(), 0);
	for end in &net.ends {
		assert_eq!(
			end.seen,
			Events {
				readable: true,
				writable: true,
				closed: true
			}
		);
	}
}

#[test]
fn survives_each_impairment() {
	let cases = [
		(
			"drop",
			Impair {
				drop: 30,
				..Impair::default()
			},
		),
		(
			"duplicate",
			Impair {
				dup: 100,
				..Impair::default()
			},
		),
		(
			"reorder",
			Impair {
				reorder: true,
				jitter_ms: 20,
				..Impair::default()
			},
		),
		(
			"delay",
			Impair {
				delay_ms: 50,
				..Impair::default()
			},
		),
	];
	for (name, impair) in cases {
		let (a, b) = payloads(2, 128 << 10, 128 << 10);
		let mut net = Net::new(cfg(), 2, a, b);
		net.add_link(1, 128, impair);
		net.run(1_000_000, |_| {});
		net.assert_delivered();
		eprintln!("{name}: settled in {:?}", net.elapsed());
	}
}

#[test]
fn switches_carriers_mid_transfer() {
	let (a, b) = payloads(3, 512 << 10, 256 << 10);
	let mut net = Net::new(cfg(), 3, a, b);
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 20,
			..Impair::default()
		},
	);
	let fast = Impair {
		delay_ms: 2,
		..Impair::default()
	};
	net.run(1_000_000, |net| match net.step {
		100 => net.add_link(2, 10, fast.clone()),
		101 | 701 => assert!(
			net.ends[0].sent < net.ends[0].out.len() || !net.ends[1].eof,
			"event after the transfer"
		),
		300 => net.usable(2, false),
		400 => net.usable(2, true),
		500 => net.down(2),
		700 => net.up(2),
		_ => {}
	});
	net.assert_delivered();
}

#[test]
fn moving_to_a_better_carrier_resends_nothing() {
	let (a, b) = payloads(4, 512 << 10, 0);
	let mut net = Net::new(cfg(), 4, a, b);
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 20,
			..Impair::default()
		},
	);
	net.run(1_000_000, |net| {
		if net.step == 100 {
			net.add_link(
				2,
				10,
				Impair {
					delay_ms: 2,
					..Impair::default()
				},
			);
		}
	});
	net.assert_delivered();
	assert_eq!(net.ends[0].s.retransmitted(), 0);
}

#[test]
fn carrier_failure_mid_transfer() {
	let (a, b) = payloads(5, 512 << 10, 512 << 10);
	let mut net = Net::new(cfg(), 5, a, b);
	net.add_link(
		1,
		10,
		Impair {
			delay_ms: 5,
			bytes_per_ms: Some(2000),
			..Impair::default()
		},
	);
	net.add_link(
		2,
		128,
		Impair {
			delay_ms: 20,
			..Impair::default()
		},
	);
	net.run(1_000_000, |net| {
		if net.step == 50 {
			net.down(1);
		}
	});
	net.assert_delivered();
	assert!(net.ends[0].s.retransmitted() > 0);
}

#[test]
fn slow_reader_is_never_overrun() {
	let (a, b) = payloads(6, 256 << 10, 0);
	let mut net = Net::new(cfg(), 6, a, b);
	net.ends[1].read_every = 97;
	net.add_link(1, 128, Impair::default());
	net.run(1_000_000, |_| {});
	net.assert_delivered();
}

#[test]
fn half_close_in_both_orders() {
	for (a_len, b_len) in [(16 << 10, 256 << 10), (256 << 10, 16 << 10)] {
		let (a, b) = payloads(7, a_len, b_len);
		let mut net = Net::new(cfg(), 7, a, b);
		net.add_link(
			1,
			128,
			Impair {
				delay_ms: 10,
				..Impair::default()
			},
		);
		net.run(1_000_000, |_| {});
		net.assert_delivered();
	}
}

#[test]
fn reset_fails_both_ends() {
	let (a, b) = payloads(8, 256 << 10, 256 << 10);
	let mut net = Net::new(cfg(), 8, a, b);
	net.add_link(
		1,
		128,
		Impair {
			bytes_per_ms: Some(1000),
			..Impair::default()
		},
	);
	net.run(100_000, |net| {
		if net.step == 20 {
			net.ends[0].s.reset("boom".to_owned());
		}
	});
	assert_eq!(net.ends[0].s.failure(), Some("boom"));
	assert_eq!(net.ends[1].s.failure(), Some("boom"));
}

#[test]
fn write_shutdown_drop_delivers_everything() {
	let (a, _) = payloads(9, 100 << 10, 0);
	let mut net = Net::new(cfg(), 9, a, Vec::new());
	net.ends[0].close_after_finish = true;
	net.ends[1].close_on_eof = true;
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 10,
			..Impair::default()
		},
	);
	net.run(100_000, |_| {});
	for end in &net.ends {
		assert_eq!(end.s.failure(), None);
		assert!(end.s.is_closed());
	}
	assert!(net.ends[1].eof);
	assert!(net.ends[1].got == net.ends[0].out);
}

#[test]
fn dropping_the_reader_stops_the_writer() {
	let (a, _) = payloads(10, 1 << 20, 0);
	let mut net = Net::new(cfg(), 10, a, Vec::new());
	net.ends[1].read = false;
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 10,
			..Impair::default()
		},
	);
	net.run(100_000, |net| {
		if net.step == 10 {
			net.ends[1].s.close();
		}
	});
	for end in &net.ends {
		assert_eq!(end.s.failure(), None);
		assert!(end.s.is_closed());
	}
	assert!(net.ends[0].stopped);
	assert!(net.ends[0].eof);
	assert!(net.ends[0].sent < net.ends[0].out.len());
}

#[test]
fn short_outage_is_survived() {
	let (a, b) = payloads(11, 256 << 10, 256 << 10);
	let mut net = Net::new(cfg(), 11, a, b);
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 10,
			..Impair::default()
		},
	);
	net.run(1_000_000, |net| match net.step {
		50 => net.down(1),
		2050 => net.up(1),
		_ => {}
	});
	net.assert_delivered();
}

#[test]
fn long_outage_fails_after_grace() {
	let (a, b) = payloads(12, 256 << 10, 256 << 10);
	let mut net = Net::new(cfg(), 12, a, b);
	net.add_link(
		1,
		128,
		Impair {
			bytes_per_ms: Some(1000),
			..Impair::default()
		},
	);
	net.run(1_000_000, |net| {
		if net.step == 50 {
			net.down(1);
		}
	});
	for end in &net.ends {
		assert!(end.s.failure().is_some_and(|e| e.contains("no transport")));
	}
	assert!(net.elapsed() >= Duration::from_secs(5));
	assert!(net.elapsed() < Duration::from_secs(6));
}

#[test]
fn probe_recovers_a_silent_drop() {
	let (a, b) = payloads(13, 256 << 10, 0);
	let mut net = Net::new(cfg(), 13, a, b);
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 5,
			..Impair::default()
		},
	);
	net.run(1_000_000, |net| {
		if net.step == 3 {
			net.link(1).lanes[0].drop_next_data = true;
		}
	});
	net.assert_delivered();
	let resent = net.ends[0].s.retransmitted();
	assert!(resent > 0 && resent <= 256 << 10, "resent {resent}");
}

#[test]
fn slow_lossless_link_retransmits_nothing() {
	let cfg = SessionConfig {
		window: 1 << 20,
		max_window: 1 << 20,
		max_frame: 64 << 10,
		rto: Duration::from_secs(1),
		max_rto: Duration::from_secs(30),
		grace: Duration::from_secs(60),
		ack_delay: Duration::from_millis(20),
	};
	let (a, _) = payloads(14, 512 << 10, 0);
	let mut net = Net::new(cfg, 14, a, Vec::new());
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 200,
			bytes_per_ms: Some(100),
			..Impair::default()
		},
	);
	net.run(100_000, |_| {});
	net.assert_delivered();
	assert_eq!(net.ends[0].s.retransmitted(), 0);
	assert!(net.elapsed() > Duration::from_secs(5));
}

fn bdp_transfer(max_window: u64) -> (Net, Duration) {
	let cfg = SessionConfig {
		window: 64 << 10,
		max_window,
		max_frame: 16 << 10,
		..cfg()
	};
	let (a, _) = payloads(15, 4 << 20, 0);
	let mut net = Net::new(cfg, 15, a, Vec::new());
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 100,
			capacity: 64 << 20,
			..Impair::default()
		},
	);
	net.run(1_000_000, |_| {});
	net.assert_delivered();
	let elapsed = net.elapsed();
	(net, elapsed)
}

#[test]
fn window_grows_to_fill_a_long_link() {
	let (fixed, fixed_time) = bdp_transfer(64 << 10);
	let (grown, grown_time) = bdp_transfer(16 << 20);
	assert_eq!(fixed.ends[1].s.recv_window, 64 << 10);
	assert!(grown.ends[1].s.recv_window > 64 << 10);
	assert!(
		grown_time * 3 < fixed_time,
		"grown window took {grown_time:?}, fixed {fixed_time:?}"
	);
}

#[test]
fn slow_reader_keeps_the_initial_window() {
	let (a, _) = payloads(16, 512 << 10, 0);
	let mut net = Net::new(cfg(), 16, a, Vec::new());
	net.ends[1].read_chunk = 512;
	net.add_link(
		1,
		128,
		Impair {
			delay_ms: 20,
			..Impair::default()
		},
	);
	net.run(1_000_000, |_| {});
	net.assert_delivered();
	assert_eq!(net.ends[1].s.recv_window, 64 << 10);
}

#[test]
fn randomized() {
	let seeds = std::env::var("PIPE_SEEDS")
		.ok()
		.and_then(|s| s.parse().ok())
		.unwrap_or(64);
	let first = std::env::var("PIPE_FIRST")
		.ok()
		.and_then(|s| s.parse().ok())
		.unwrap_or(0);
	for seed in first..seeds {
		let mut rng = Rng::new(seed);
		let one_way = rng.chance(200);
		let (a, b) = payloads(
			seed,
			rng.below(160 << 10) as usize,
			if one_way {
				0
			} else {
				rng.below(160 << 10) as usize
			},
		);
		let window = [16u64 << 10, 64 << 10, 256 << 10][rng.below(3) as usize];
		let cfg = SessionConfig {
			window,
			max_window: window << rng.below(3),
			max_frame: (1usize << (10 + rng.below(5))).min(window as usize),
			..cfg()
		};
		let mut net = Net::new(cfg, seed, a, b);
		if one_way {
			net.ends[0].close_after_finish = true;
			net.ends[1].close_on_eof = true;
		}
		net.ends[0].chunk = 1 + rng.below(16 << 10) as usize;
		net.ends[1].chunk = 1 + rng.below(16 << 10) as usize;
		net.ends[1].read_every = 1 + rng.below(20);
		let links = 1 + rng.below(2) as u32;
		for id in 1..=links {
			let impair = Impair {
				drop: rng.below(20),
				dup: rng.below(50),
				reorder: rng.chance(300),
				delay_ms: rng.below(40),
				jitter_ms: rng.below(10),
				..Impair::default()
			};
			net.add_link(id, if id == 1 { 128 } else { 10 }, impair);
		}
		let mut down_until: Vec<Option<u64>> = vec![None; links as usize];
		net.run(2_000_000, |net| {
			let step = net.step;
			for id in 1..=links {
				let slot = &mut down_until[id as usize - 1];
				match *slot {
					Some(until) if step >= until => {
						*slot = None;
						net.up(id);
					}
					None if net.rng.chance(2) => {
						*slot = Some(step + 1 + net.rng.below(1500));
						net.down(id);
					}
					None if id != 1 && net.rng.chance(2) => {
						let usable = net.rng.chance(500);
						net.usable(id, usable);
					}
					_ => {}
				}
			}
		});
		if one_way {
			for end in &net.ends {
				assert_eq!(end.s.failure(), None, "seed {seed}");
				assert!(end.s.is_closed());
			}
			assert!(
				net.ends[1].eof && net.ends[1].got == net.ends[0].out,
				"seed {seed}"
			);
		} else {
			net.assert_delivered();
		}
	}
}
