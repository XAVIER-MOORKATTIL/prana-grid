use std::io::{self, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::crypto::websocket_accept;
use crate::protocol::{SENSOR_FRAME_SIZE, SensorFrame};
use crate::wal::WalEngine;

const MAX_HTTP_HEADER_SIZE: usize = 16 * 1024;
const MAX_MESSAGE_SIZE: usize = 1024 * 1024;
const ACK_VALID: u16 = 0;
const ACK_CORRUPT: u16 = 1;
const STATIC_FILES: &[(&str, &str, &str)] = &[
    ("/", "web/index.html", "text/html; charset=utf-8"),
    ("/index.html", "web/index.html", "text/html; charset=utf-8"),
    (
        "/app.js",
        "web/app.js",
        "application/javascript; charset=utf-8",
    ),
    ("/prana_dsp.wasm", "web/prana_dsp.wasm", "application/wasm"),
];

struct SharedState {
    wal: Mutex<WalEngine>,
    total_frames_ingested: AtomicU64,
    corrupted_frames_dropped: AtomicU64,
    chaos_packets_attempted: AtomicU64,
    chaos_packets_lost: AtomicU64,
    subscribers: Mutex<Vec<Arc<Mutex<TcpStream>>>>,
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
                chaos_packets_attempted: AtomicU64::new(0),
                chaos_packets_lost: AtomicU64::new(0),
                subscribers: Mutex::new(Vec::new()),
            }),
        })
    }

    pub fn bind_address_from_env() -> String {
        let port = std::env::var("PORT").ok();
        resolve_bind_address(port, std::env::var("BIND_ADDR").ok())
    }

    pub fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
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

    pub fn run_with_simulation(self) -> io::Result<()> {
        let state = Arc::clone(&self.state);
        thread::spawn(move || simulate_telemetry(&state));
        self.run()
    }

    pub fn run_with_chaos(self) -> io::Result<()> {
        let state = Arc::clone(&self.state);
        thread::spawn(move || simulate_chaotic_telemetry(&state));
        self.run()
    }
}

fn resolve_bind_address(port: Option<String>, bind_addr: Option<String>) -> String {
    let bind_addr = bind_addr.unwrap_or_else(|| {
        if port.is_some() {
            "0.0.0.0".to_owned()
        } else {
            "127.0.0.1".to_owned()
        }
    });
    format!("{bind_addr}:{}", port.unwrap_or_else(|| "9001".to_owned()))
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

    let upgrade_requested = headers
        .get("upgrade")
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"));
    if !upgrade_requested {
        return serve_static(&mut stream, request_line);
    }

    let path = match request_line {
        "GET / HTTP/1.1" => "/",
        "GET /stream HTTP/1.1" => "/stream",
        _ => "",
    };
    let key = headers
        .get("sec-websocket-key")
        .map(String::as_str)
        .unwrap_or("");
    let valid_upgrade = !path.is_empty()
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
    if path == "/stream" {
        handle_dashboard(&mut stream, state)
    } else {
        handle_websocket(&mut stream, state)
    }
}

fn serve_static(stream: &mut TcpStream, request_line: &str) -> io::Result<()> {
    if !request_line.starts_with("GET ") || !request_line.ends_with(" HTTP/1.1") {
        return write_http_error(stream, "405 Method Not Allowed");
    }
    let path = &request_line[4..request_line.len() - " HTTP/1.1".len()];
    let Some((_, file_path, content_type)) =
        STATIC_FILES.iter().find(|(route, _, _)| *route == path)
    else {
        return write_http_error(stream, "404 Not Found");
    };

    match std::fs::read(file_path) {
        Ok(body) => {
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )?;
            stream.write_all(&body)?;
            stream.flush()
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            write_http_error(stream, "404 Not Found")
        }
        Err(error) => Err(error),
    }
}

fn write_http_error(stream: &mut TcpStream, status: &str) -> io::Result<()> {
    stream.write_all(
        format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes(),
    )?;
    stream.flush()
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
    let wal = state
        .wal
        .lock()
        .map_err(|_| io::Error::other("WAL mutex poisoned"))?;
    let index_occupancy = wal.index().len();
    let out_of_order_recovered = wal.out_of_order_recovered();
    let sequence_gaps_detected = wal.sequence_gaps_detected();
    drop(wal);
    let chaos_packets_attempted = state.chaos_packets_attempted.load(Ordering::Relaxed);
    let chaos_packets_lost = state.chaos_packets_lost.load(Ordering::Relaxed);
    let packet_loss_percent = if chaos_packets_attempted == 0 {
        0.0
    } else {
        chaos_packets_lost as f64 * 100.0 / chaos_packets_attempted as f64
    };
    let body = format!(
        "{{\"total_frames_ingested\":{},\"corrupted_frames_dropped\":{},\"index_occupancy\":{index_occupancy},\"out_of_order_recovered\":{out_of_order_recovered},\"sequence_gaps_detected\":{sequence_gaps_detected},\"chaos_packets_attempted\":{chaos_packets_attempted},\"chaos_packets_lost\":{chaos_packets_lost},\"packet_loss_percent\":{packet_loss_percent:.2}}}",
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
            ingest_frame(state, &frame)?;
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

fn ingest_frame(state: &SharedState, frame: &SensorFrame) -> io::Result<()> {
    let committed_frame = {
        let mut wal = state
            .wal
            .lock()
            .map_err(|_| io::Error::other("WAL mutex poisoned"))?;
        let committed = wal.queue_frame(frame)?;
        if let Some((committed_frame, offset)) = committed {
            wal.flush()?;
            if wal
                .index()
                .get(committed_frame.device_id, committed_frame.timestamp_ms)
                != Some(offset)
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "WAL index does not contain the committed sensor frame",
                ));
            }
            Some(committed_frame)
        } else {
            None
        }
    };
    state.total_frames_ingested.fetch_add(1, Ordering::Relaxed);
    if let Some(frame) = committed_frame {
        broadcast_frame(state, &frame.to_bytes())?;
    }
    Ok(())
}

fn broadcast_frame(state: &SharedState, bytes: &[u8; SENSOR_FRAME_SIZE]) -> io::Result<()> {
    let subscribers = state
        .subscribers
        .lock()
        .map_err(|_| io::Error::other("dashboard subscriber mutex poisoned"))?
        .clone();
    let mut disconnected = Vec::new();
    for subscriber in subscribers {
        let mut stream = subscriber
            .lock()
            .map_err(|_| io::Error::other("dashboard stream mutex poisoned"))?;
        if let Err(error) = write_server_frame(&mut stream, 0x2, bytes) {
            eprintln!("Dashboard subscriber disconnected during broadcast: {error}");
            disconnected.push(Arc::clone(&subscriber));
        }
    }
    if !disconnected.is_empty() {
        let mut subscribers = state
            .subscribers
            .lock()
            .map_err(|_| io::Error::other("dashboard subscriber mutex poisoned"))?;
        subscribers.retain(|subscriber| {
            !disconnected
                .iter()
                .any(|closed| Arc::ptr_eq(subscriber, closed))
        });
    }
    Ok(())
}

fn handle_dashboard(stream: &mut TcpStream, state: &SharedState) -> io::Result<()> {
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let sender = Arc::new(Mutex::new(stream.try_clone()?));
    state
        .subscribers
        .lock()
        .map_err(|_| io::Error::other("dashboard subscriber mutex poisoned"))?
        .push(Arc::clone(&sender));

    let result = loop {
        let frame = match read_client_frame(stream) {
            Ok(Some(frame)) => frame,
            Ok(None) => break Ok(()),
            Err(error) => break Err(error),
        };
        match frame.opcode {
            0x8 => match sender.lock() {
                Ok(mut sender) => break write_server_frame(&mut sender, 0x8, &frame.payload),
                Err(_) => break Err(io::Error::other("dashboard stream mutex poisoned")),
            },
            0x9 => match sender.lock() {
                Ok(mut sender) => {
                    if let Err(error) = write_server_frame(&mut sender, 0xA, &frame.payload) {
                        break Err(error);
                    }
                }
                Err(_) => break Err(io::Error::other("dashboard stream mutex poisoned")),
            },
            0xA => {}
            _ => {
                break Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "dashboard WebSocket is read-only",
                ));
            }
        }
    };
    state
        .subscribers
        .lock()
        .map_err(|_| io::Error::other("dashboard subscriber mutex poisoned"))?
        .retain(|subscriber| !Arc::ptr_eq(subscriber, &sender));
    result
}

fn simulate_telemetry(state: &SharedState) {
    const SAMPLE_RATE: f32 = 1024.0;
    let start = Instant::now();
    let start_timestamp_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(timestamp) => timestamp.as_millis() as u64,
        Err(error) => {
            eprintln!("Telemetry simulation cannot read system time: {error}");
            return;
        }
    };
    let mut sequence = 0_u64;
    loop {
        let phase = std::f32::consts::TAU * 50.0 * sequence as f32 / SAMPLE_RATE;
        let voltage = 230_000.0
            + 23_000.0 * phase.sin()
            + 2_300.0 * (3.0 * phase).sin()
            + 1_150.0 * (5.0 * phase).sin();
        let current = 12_000.0 + 1_200.0 * (phase - 0.2).sin();
        let frame = SensorFrame::new(
            1,
            start_timestamp_ms.saturating_add(sequence.saturating_mul(1_000) / SAMPLE_RATE as u64),
            voltage.round() as u32,
            current.round() as u32,
        );
        if let Err(error) = ingest_frame(state, &frame) {
            eprintln!("Telemetry simulation stopped: {error}");
            return;
        }
        sequence = sequence.wrapping_add(1);
        let deadline = start + Duration::from_secs_f64(sequence as f64 / f64::from(SAMPLE_RATE));
        if let Some(wait) = deadline.checked_duration_since(Instant::now()) {
            thread::sleep(wait);
        }
    }
}

fn simulate_chaotic_telemetry(state: &SharedState) {
    const SAMPLE_RATE: f32 = 1024.0;
    let start = Instant::now();
    let start_timestamp_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(timestamp) => timestamp.as_millis() as u64,
        Err(error) => {
            eprintln!("Chaos telemetry cannot read system time: {error}");
            return;
        }
    };
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |duration| duration.as_nanos() as u64);
    let mut random = ChaosRandom::new(seed);
    let mut sequence = 0_u64;
    let mut delayed_frame = None;
    loop {
        let phase = std::f32::consts::TAU * 50.0 * sequence as f32 / SAMPLE_RATE;
        let voltage = 230_000.0
            + 23_000.0 * phase.sin()
            + 2_300.0 * (3.0 * phase).sin()
            + 1_150.0 * (5.0 * phase).sin();
        let current = 12_000.0 + 1_200.0 * (phase - 0.2).sin();
        let frame = SensorFrame::new(
            1,
            start_timestamp_ms.saturating_add(sequence.saturating_mul(1_000) / SAMPLE_RATE as u64),
            voltage.round() as u32,
            current.round() as u32,
        );
        state
            .chaos_packets_attempted
            .fetch_add(1, Ordering::Relaxed);

        if random.percent() < 40 {
            state.chaos_packets_lost.fetch_add(1, Ordering::Relaxed);
        } else if random.percent() < 2 {
            ingest_corrupted_chaos_frame(state, &frame);
        } else if let Some(delayed) = delayed_frame.take() {
            if let Err(error) =
                ingest_frame(state, &frame).and_then(|()| ingest_frame(state, &delayed))
            {
                eprintln!("Chaos telemetry stopped: {error}");
                return;
            }
        } else if random.percent() < 25 {
            delayed_frame = Some(frame);
        } else if let Err(error) = ingest_frame(state, &frame) {
            eprintln!("Chaos telemetry stopped: {error}");
            return;
        }

        sequence = sequence.wrapping_add(1);
        let deadline = start + Duration::from_secs_f64(sequence as f64 / f64::from(SAMPLE_RATE));
        if let Some(wait) = deadline.checked_duration_since(Instant::now()) {
            thread::sleep(wait);
        }
    }
}

fn ingest_corrupted_chaos_frame(state: &SharedState, frame: &SensorFrame) {
    let mut bytes = frame.to_bytes();
    bytes[20] ^= 0x01;
    if SensorFrame::from_bytes(&bytes).is_err() {
        state
            .corrupted_frames_dropped
            .fetch_add(1, Ordering::Relaxed);
        state.chaos_packets_lost.fetch_add(1, Ordering::Relaxed);
    } else {
        eprintln!("Chaos CRC32 corruption unexpectedly passed validation");
    }
}

struct ChaosRandom(u64);

impl ChaosRandom {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn percent(&mut self) -> u64 {
        self.next() % 100
    }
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

    use super::{SharedState, handle_websocket, read_client_frame, resolve_bind_address};

    #[test]
    fn resolves_local_and_deployment_bind_addresses() {
        assert_eq!(resolve_bind_address(None, None), "127.0.0.1:9001");
        assert_eq!(
            resolve_bind_address(Some("4321".to_owned()), None),
            "0.0.0.0:4321"
        );
        assert_eq!(
            resolve_bind_address(Some("4321".to_owned()), Some("127.0.0.2".to_owned())),
            "127.0.0.2:4321"
        );
    }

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
            chaos_packets_attempted: Default::default(),
            chaos_packets_lost: Default::default(),
            subscribers: Mutex::new(Vec::new()),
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
