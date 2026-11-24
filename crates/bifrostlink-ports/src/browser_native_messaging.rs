use std::io;
use std::process::Stdio;

use bifrostlink::Port;
use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, stdin, stdout};
use tokio::process::Command;
use tokio::select;
use tokio::sync::mpsc::{Receiver, UnboundedSender};
use tracing::{debug, error};

use crate::k8;

pub const MAX_HOST_MESSAGE: usize = 1024 * 1024;

fn is_clean_end(e: &io::Error) -> bool {
	matches!(
		e.kind(),
		io::ErrorKind::UnexpectedEof
			| io::ErrorKind::BrokenPipe
			| io::ErrorKind::ConnectionReset
			| io::ErrorKind::ConnectionAborted
	)
}

fn encode_message(msg: &[u8]) -> io::Result<Vec<u8>> {
	serde_json::to_vec(&k8::encode(msg)).map_err(io::Error::other)
}

fn decode_message(json: &[u8]) -> io::Result<Bytes> {
	let encoded: String =
		serde_json::from_slice(json).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
	let msg = k8::decode(&encoded)
		.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid k8 string"))?;
	Ok(Bytes::from(msg))
}

async fn read_message<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Bytes> {
	let mut len = [0; 4];
	reader.read_exact(&mut len).await?;
	let mut json = vec![0; u32::from_ne_bytes(len) as usize];
	reader.read_exact(&mut json).await?;
	decode_message(&json)
}

async fn write_message<W: AsyncWrite + Unpin>(writer: &mut W, msg: &[u8]) -> io::Result<()> {
	let json = encode_message(msg)?;
	if json.len() > MAX_HOST_MESSAGE {
		return Err(io::Error::new(
			io::ErrorKind::InvalidInput,
			format!(
				"a {} byte message exceeds the {MAX_HOST_MESSAGE} bytes browsers accept from a native host",
				json.len()
			),
		));
	}
	let len = u32::try_from(json.len()).expect("bounded by MAX_HOST_MESSAGE");
	writer.write_all(&len.to_ne_bytes()).await?;
	writer.write_all(&json).await?;
	writer.flush().await
}

async fn run<R, W>(
	mut reader: R,
	mut writer: W,
	mut rx: Receiver<Bytes>,
	tx: UnboundedSender<Bytes>,
) where
	R: AsyncRead + Unpin,
	W: AsyncWrite + Unpin,
{
	let input = async {
		loop {
			match read_message(&mut reader).await {
				Ok(msg) => {
					if tx.send(msg).is_err() {
						break;
					}
				}
				Err(e) => {
					if is_clean_end(&e) {
						debug!("native messaging read ended: {e}");
					} else {
						error!("native messaging read failed: {e}");
					}
					break;
				}
			}
		}
		debug!("input stream end");
	};
	let output = async {
		while let Some(msg) = rx.recv().await {
			if let Err(e) = write_message(&mut writer, &msg).await {
				if e.kind() == io::ErrorKind::InvalidInput {
					error!("dropping a message: {e}");
					continue;
				}
				if is_clean_end(&e) {
					debug!("native messaging write ended: {e}");
				} else {
					error!("native messaging write failed: {e}");
				}
				break;
			}
		}
		debug!("output stream end");
	};
	select! {
		_ = input => {}
		_ = output => {}
	}
}

pub fn browser_native_messaging_port() -> Port {
	Port::new(|rx, tx| run(stdin(), stdout(), rx, tx))
}

pub async fn start_browser_native_messaging_extension(mut cmd: Command) -> io::Result<Port> {
	cmd.stdin(Stdio::piped());
	cmd.stdout(Stdio::piped());
	cmd.stderr(Stdio::inherit());
	let mut proc = cmd.spawn()?;
	let stdout = proc.stdout.take().expect("stdout piped");
	let stdin = proc.stdin.take().expect("stdin piped");
	Ok(Port::new(|rx, tx| async move {
		let _proc = proc;
		run(stdout, stdin, rx, tx).await
	}))
}

#[cfg(test)]
mod tests {
	use tokio::io::duplex;
	use tokio::sync::mpsc::{channel, unbounded_channel};

	use super::*;

	const ESCAPES: &[u8] = &[
		0x08, 0x09, 0x0a, 0x0c, 0x0d, 0x22, 0x5c, 0x1f, 0x7f, 0x88, 0x00, 0xa2, 0xdc,
	];
	const ESCAPES_JSON: &[u8] = &[
		0x22, 0x5c, 0x62, 0x5c, 0x74, 0x5c, 0x6e, 0x5c, 0x66, 0x5c, 0x72, 0x5c, 0x22, 0x5c, 0x5c,
		0x5c, 0x75, 0x30, 0x30, 0x31, 0x66, 0x7f, 0x5c, 0x62, 0x5c, 0x75, 0x30, 0x30, 0x30, 0x30,
		0x5c, 0x22, 0x5c, 0x5c, 0x5c, 0x75, 0x30, 0x30, 0x30, 0x30, 0x5c, 0x75, 0x30, 0x30, 0x31,
		0x61, 0x22,
	];
	const LATIN1: &[u8] = &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x0a];
	const LATIN1_JSON: &[u8] = &[
		0x22, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x5c, 0x6e, 0xc3, 0xbf, 0x5c, 0x75,
		0x30, 0x30, 0x30, 0x30, 0x22,
	];

	fn frame(json: &[u8]) -> Vec<u8> {
		let mut out = u32::try_from(json.len()).unwrap().to_ne_bytes().to_vec();
		out.extend_from_slice(json);
		out
	}

	#[tokio::test]
	async fn writes_reference_frames() {
		for (msg, json) in [(ESCAPES, ESCAPES_JSON), (LATIN1, LATIN1_JSON)] {
			let mut out = Vec::new();
			write_message(&mut out, msg).await.unwrap();
			assert_eq!(out, frame(json));
		}
	}

	#[tokio::test]
	async fn reads_reference_frames() {
		for (msg, json) in [
			(ESCAPES, ESCAPES_JSON),
			(LATIN1, LATIN1_JSON),
			(
				&[0x80; 8],
				b"\"\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000\\u00ff\\u0000\"",
			),
		] {
			let input = frame(json);
			let read = read_message(&mut input.as_slice()).await.unwrap();
			assert_eq!(&read[..], msg);
		}
	}

	#[tokio::test]
	async fn rejects_malformed() {
		for json in [
			&b"[1]"[..],
			b"not json",
			br#""\u0000"#,
			br#""a""#,
			b"\"\\u0100\\u0000\"",
		] {
			let input = frame(json);
			let err = read_message(&mut input.as_slice()).await.unwrap_err();
			assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{json:?}");
		}
	}

	#[tokio::test]
	async fn refuses_messages_browsers_reject() {
		let mut out = Vec::new();
		let err = write_message(&mut out, &[0x7f; MAX_HOST_MESSAGE])
			.await
			.unwrap_err();
		assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
		assert!(out.is_empty());
		let json_len = |n| encode_message(&vec![0x41; n]).unwrap().len();
		assert_eq!(json_len(564_613), MAX_HOST_MESSAGE - 7);
		assert_eq!(json_len(564_620), MAX_HOST_MESSAGE + 6);
		write_message(&mut out, &vec![0x41; 564_613]).await.unwrap();
		assert_eq!(out.len(), 4 + MAX_HOST_MESSAGE - 7);
		let err = write_message(&mut Vec::new(), &vec![0x41; 564_620])
			.await
			.unwrap_err();
		assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
	}

	#[tokio::test]
	async fn drops_oversized_messages_and_keeps_pumping() {
		let (host_in, _browser_out) = duplex(1024);
		let (host_out, mut browser_in) = duplex(1024);
		let (port_tx, rx) = channel(1);
		let (tx, _port_rx) = unbounded_channel();
		let task = tokio::spawn(run(host_in, host_out, rx, tx));

		port_tx
			.send(Bytes::from(vec![0x41; MAX_HOST_MESSAGE]))
			.await
			.unwrap();
		port_tx.send(Bytes::from_static(LATIN1)).await.unwrap();
		let mut buf = vec![0; frame(LATIN1_JSON).len()];
		browser_in.read_exact(&mut buf).await.unwrap();
		assert_eq!(buf, frame(LATIN1_JSON));
		task.abort();
	}

	#[tokio::test]
	async fn pumps_until_malformed_input() {
		let (host_in, mut browser_out) = duplex(1024);
		let (host_out, mut browser_in) = duplex(1024);
		let (port_tx, rx) = channel(1);
		let (tx, mut port_rx) = unbounded_channel();
		let task = tokio::spawn(run(host_in, host_out, rx, tx));

		browser_out.write_all(&frame(LATIN1_JSON)).await.unwrap();
		assert_eq!(&port_rx.recv().await.unwrap()[..], LATIN1);

		port_tx.send(Bytes::from_static(ESCAPES)).await.unwrap();
		let mut buf = vec![0; frame(ESCAPES_JSON).len()];
		browser_in.read_exact(&mut buf).await.unwrap();
		assert_eq!(buf, frame(ESCAPES_JSON));

		browser_out.write_all(&frame(b"{}")).await.unwrap();
		task.await.unwrap();
		assert!(port_rx.recv().await.is_none());
	}
}
