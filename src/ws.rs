use std::io::{self, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::crypto::websocket_accept;
use crate::protocol::{SENSOR_FRAME_SIZE, SensorFrame};
use crate::wal::WalEngine;

const MAX_HTTP_HEADER_SIZE: usize = 16 * 1024;
const MAX_MESSAGE_SIZE: usize = 1024 * 1024;
const ACK_VALID: u16 = 0;
const ACK_CORRUPT: u16 = 1;

struct SharedState {
    wal: Mutex<WalEngine>,
    total_frames_ingested: AtomicU64,
    corrupted_frames_dropped: AtomicU64,
}

pub struct WsServer {
    listener: TcpListener,
    state: Arc<SharedState>,
}

impl WsServer {
    pub fn bind(address: &str) -> io::Result<Self> {
        let listener = TcpListener::bind(address)?;
        let wal = WalEngine::open()?;
        Ok(Self {
            listener,
            state: Arc::new(SharedState {
                wal: Mutex::new(wal),
                total_frames_ingested: AtomicU64::new(0),
                corrupted_frames_dropped: AtomicU64::new(0),
            }),
        })
    }

    pub fn index_occupancy(&self) -> io::Result<usize> {
        let wal = self
            .state
            .wal
            .lock()
            .map_err(|_| io::Error::other("WAL mutex poisoned"))?;
        Ok(wal.index().len())
    }

    pub fn run(self) -> io::Result<()> {
        for incoming in self.listener.incoming() {
            match incoming {
                Ok(stream) => {
                    let state = Arc::clone(&self.state);
                    thread::spawn(move || {
                        if let Err(error) = handle_connection(stream, &state) {
                            eprintln!("WebSocket client connection ended: {error}");
                        }
                    });
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

fn handle_connection(mut stream: TcpStream, state: &SharedState) -> io::Result<()> {
    let request = read_http_headers(&mut stream)?;
    let request_text = std::str::from_utf8(&request)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "HTTP headers are not UTF-8"))?;
    let mut lines = request_text.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing HTTP request line"))?;
    let headers = parse_headers(lines)?;

    if request_line == "GET /health HTTP/1.1" {
        return write_health_response(&mut stream, state);
    }

    let key = headers
        .get("sec-websocket-key")
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing WebSocket key"))?;
    let valid_upgrade = request_line == "GET / HTTP/1.1"
        && headers
            .get("upgrade")
            .is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
        && headers.get("connection").is_some_and(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        })
        && headers
            .get("sec-websocket-version")
            .is_some_and(|value| value == "13");
    if !valid_upgrade || key.is_empty() {
        stream.write_all(
            b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        )?;
        return Ok(());
    }

    let accept = websocket_accept(key);
    write!(
        stream,
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    )?;
    stream.flush()?;
    handle_websocket(&mut stream, state)
}

fn read_http_headers(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut request = Vec::new();
    let mut byte = [0_u8; 1];
    while request.len() < MAX_HTTP_HEADER_SIZE {
        match stream.read(&mut byte)? {
            0 => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "incomplete HTTP headers",
                ));
            }
            _ => request.push(byte[0]),
        }
        if request.ends_with(b"\r\n\r\n") {
            return Ok(request);
        }
    }
    Err(io::Error::new(
        ErrorKind::InvalidData,
        "HTTP headers exceed the configured limit",
    ))
}

fn parse_headers<'a>(
    lines: impl Iterator<Item = &'a str>,
) -> io::Result<std::collections::HashMap<String, String>> {
    let mut headers = std::collections::HashMap::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "malformed HTTP header"))?;
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
    Ok(headers)
}

fn write_health_response(stream: &mut TcpStream, state: &SharedState) -> io::Result<()> {
    let index_occupancy = state
        .wal
        .lock()
        .map_err(|_| io::Error::other("WAL mutex poisoned"))?
        .index()
        .len();
    let body = format!(
        "{{\"total_frames_ingested\":{},\"corrupted_frames_dropped\":{},\"index_occupancy\":{index_occupancy}}}",
        state.total_frames_ingested.load(Ordering::Relaxed),
        state.corrupted_frames_dropped.load(Ordering::Relaxed)
    );
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush()
}

struct WebSocketFrame {
    fin: bool,
    opcode: u8,
    payload: Vec<u8>,
}

fn read_client_frame(stream: &mut TcpStream) -> io::Result<Option<WebSocketFrame>> {
    let mut first = [0_u8; 1];
    if stream.read(&mut first)? == 0 {
        return Ok(None);
    }
    let mut second = [0_u8; 1];
    stream.read_exact(&mut second)?;
    let fin = first[0] & 0x80 != 0;
    let opcode = first[0] & 0x0F;
    if first[0] & 0x70 != 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "WebSocket reserved bits must be zero",
        ));
    }
    if second[0] & 0x80 == 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "client WebSocket frames must be masked",
        ));
    }

    let short_length = u64::from(second[0] & 0x7F);
    let length = match short_length {
        126 => {
            let mut extended = [0; 2];
            stream.read_exact(&mut extended)?;
            let length = u64::from(u16::from_be_bytes(extended));
            if length < 126 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "non-minimal WebSocket payload length",
                ));
            }
            length
        }
        127 => {
            let mut extended = [0; 8];
            stream.read_exact(&mut extended)?;
            let length = u64::from_be_bytes(extended);
            if length < 65_536 || length >> 63 != 0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid WebSocket payload length",
                ));
            }
            length
        }
        length => length,
    };

    let is_control = opcode & 0x08 != 0;
    if is_control && (!fin || length > 125) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid WebSocket control frame",
        ));
    }
    let length = usize::try_from(length)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "WebSocket frame too large"))?;
    if length > MAX_MESSAGE_SIZE {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "WebSocket frame exceeds the configured limit",
        ));
    }

    let mut mask = [0_u8; 4];
    stream.read_exact(&mut mask)?;
    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload)?;
    for (index, byte) in payload.iter_mut().enumerate() {
        *byte ^= mask[index % mask.len()];
    }
    Ok(Some(WebSocketFrame {
        fin,
        opcode,
        payload,
    }))
}

fn handle_websocket(stream: &mut TcpStream, state: &SharedState) -> io::Result<()> {
    let mut fragmented_message: Option<Vec<u8>> = None;
    while let Some(frame) = read_client_frame(stream)? {
        match frame.opcode {
            0x0 => {
                let message = fragmented_message.as_mut().ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidData, "unexpected continuation frame")
                })?;
                if message.len() + frame.payload.len() > MAX_MESSAGE_SIZE {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "fragmented WebSocket message exceeds the configured limit",
                    ));
                }
                message.extend_from_slice(&frame.payload);
                if frame.fin {
                    process_binary_message(stream, state, message)?;
                    fragmented_message = None;
                }
            }
            0x2 => {
                if fragmented_message.is_some() {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "new data frame arrived before fragmented message completed",
                    ));
                }
                if frame.fin {
                    process_binary_message(stream, state, &frame.payload)?;
                } else {
                    fragmented_message = Some(frame.payload);
                }
            }
            0x8 => {
                write_server_frame(stream, 0x8, &frame.payload)?;
                return Ok(());
            }
            0x9 => write_server_frame(stream, 0xA, &frame.payload)?,
            0xA => {}
            _ => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "unsupported WebSocket opcode",
                ));
            }
        }
    }
    Ok(())
}

fn process_binary_message(
    stream: &mut TcpStream,
    state: &SharedState,
    payload: &[u8],
) -> io::Result<()> {
    let device_id = payload
        .get(..4)
        .and_then(|bytes| bytes.try_into().ok())
        .map(u32::from_be_bytes)
        .unwrap_or(0);
    let status = if let Ok(bytes) = <&[u8; SENSOR_FRAME_SIZE]>::try_from(payload) {
        if let Ok(frame) = SensorFrame::from_bytes(bytes) {
            let mut wal = state
                .wal
                .lock()
                .map_err(|_| io::Error::other("WAL mutex poisoned"))?;
            let offset = wal.append_frame(&frame)?;
            wal.flush()?;
            if wal.index().get(frame.device_id, frame.timestamp_ms) != Some(offset) {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "WAL index does not contain the committed sensor frame",
                ));
            }
            state.total_frames_ingested.fetch_add(1, Ordering::Relaxed);
            ACK_VALID
        } else {
            state
                .corrupted_frames_dropped
                .fetch_add(1, Ordering::Relaxed);
            ACK_CORRUPT
        }
    } else {
        state
            .corrupted_frames_dropped
            .fetch_add(1, Ordering::Relaxed);
        ACK_CORRUPT
    };

    let mut acknowledgement = [0_u8; 8];
    acknowledgement[0..2].copy_from_slice(&[0xAC, 0x01]);
    acknowledgement[2..6].copy_from_slice(&device_id.to_be_bytes());
    acknowledgement[6..8].copy_from_slice(&status.to_be_bytes());
    write_server_frame(stream, 0x2, &acknowledgement)
}

fn write_server_frame(stream: &mut TcpStream, opcode: u8, payload: &[u8]) -> io::Result<()> {
    let mut header = vec![0x80 | opcode];
    match payload.len() {
        length @ 0..=125 => header.push(length as u8),
        length @ 126..=65_535 => {
            header.push(126);
            header.extend_from_slice(&(length as u16).to_be_bytes());
        }
        length => {
            header.push(127);
            header.extend_from_slice(&(length as u64).to_be_bytes());
        }
    }
    stream.write_all(&header)?;
    stream.write_all(payload)?;
    stream.flush()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::protocol::SensorFrame;
    use crate::wal::WalEngine;

    use super::{SharedState, handle_websocket, read_client_frame};

    #[test]
    fn reads_masked_16_bit_and_64_bit_payload_lengths() {
        for length in [130, 65_536] {
            let (mut client, mut server) = connected_streams();
            let payload: Vec<u8> = (0..length).map(|index| (index % 251) as u8).collect();
            let expected = payload.clone();
            let writer = thread::spawn(move || {
                let mut frame = vec![0x82, 0x80 | if length <= 65_535 { 126 } else { 127 }];
                if length <= 65_535 {
                    frame.extend_from_slice(&(length as u16).to_be_bytes());
                } else {
                    frame.extend_from_slice(&(length as u64).to_be_bytes());
                }
                let mask = [0x12, 0x34, 0x56, 0x78];
                frame.extend_from_slice(&mask);
                frame.extend(
                    payload
                        .iter()
                        .enumerate()
                        .map(|(index, byte)| byte ^ mask[index % mask.len()]),
                );
                client.write_all(&frame[..3]).unwrap();
                client.write_all(&frame[3..]).unwrap();
            });

            let frame = read_client_frame(&mut server).unwrap().unwrap();
            assert_eq!(frame.opcode, 0x2);
            assert!(frame.fin);
            assert_eq!(frame.payload, expected);
            writer.join().unwrap();
        }
    }

    #[test]
    fn reassembles_fragments_and_answers_interleaved_ping() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("prana-ws-{unique}"));
        let path = directory.join("test.wal");
        fs::create_dir_all(&directory).unwrap();
        let state = Arc::new(SharedState {
            wal: Mutex::new(WalEngine::open_path(&path).unwrap()),
            total_frames_ingested: Default::default(),
            corrupted_frames_dropped: Default::default(),
        });
        let (mut client, mut server) = connected_streams();
        let server_state = Arc::clone(&state);
        let server_thread = thread::spawn(move || handle_websocket(&mut server, &server_state));
        let frame = SensorFrame::new(9, 123, 3300, 100).to_bytes();

        write_masked_frame(&mut client, 0x2, false, &frame[..10], [1, 2, 3, 4]);
        write_masked_frame(&mut client, 0x9, true, b"p", [5, 6, 7, 8]);
        let mut pong_header = [0_u8; 2];
        client.read_exact(&mut pong_header).unwrap();
        assert_eq!(pong_header, [0x8A, 1]);
        let mut pong = [0_u8; 1];
        client.read_exact(&mut pong).unwrap();
        assert_eq!(pong, *b"p");

        write_masked_frame(&mut client, 0x0, true, &frame[10..], [9, 10, 11, 12]);
        let mut acknowledgement_header = [0_u8; 2];
        client.read_exact(&mut acknowledgement_header).unwrap();
        assert_eq!(acknowledgement_header, [0x82, 8]);
        let mut acknowledgement = [0_u8; 8];
        client.read_exact(&mut acknowledgement).unwrap();
        assert_eq!(&acknowledgement[..2], &[0xAC, 0x01]);
        assert_eq!(&acknowledgement[2..6], &9_u32.to_be_bytes());
        assert_eq!(&acknowledgement[6..8], &0_u16.to_be_bytes());

        write_masked_frame(&mut client, 0x8, true, &[], [13, 14, 15, 16]);
        server_thread.join().unwrap().unwrap();
        assert_eq!(state.total_frames_ingested.load(Ordering::Relaxed), 1);
        fs::remove_dir_all(directory).unwrap();
    }

    fn connected_streams() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let client_thread = thread::spawn(move || TcpStream::connect(address).unwrap());
        let (server, _) = listener.accept().unwrap();
        let client = client_thread.join().unwrap();
        (client, server)
    }

    fn write_masked_frame(
        stream: &mut TcpStream,
        opcode: u8,
        fin: bool,
        payload: &[u8],
        mask: [u8; 4],
    ) {
        assert!(payload.len() <= 125);
        let mut frame = vec![
            (if fin { 0x80 } else { 0 }) | opcode,
            0x80 | payload.len() as u8,
        ];
        frame.extend_from_slice(&mask);
        frame.extend(
            payload
                .iter()
                .enumerate()
                .map(|(index, byte)| byte ^ mask[index % mask.len()]),
        );
        stream.write_all(&frame).unwrap();
    }
}
