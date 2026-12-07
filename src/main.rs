mod crypto;
mod index;
mod protocol;
mod wal;
mod ws;

use std::io::{self, ErrorKind, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use crypto::websocket_accept;
use index::MAX_INDEX_ENTRIES;
use protocol::SensorFrame;
use wal::JITTER_WINDOW_FRAMES;
use ws::WsServer;

const CLIENT_COUNT: u32 = 4;
const VALID_FRAMES_PER_CLIENT: u64 = 2_500;
const CORRUPT_INTERVAL: u64 = 20;

fn main() -> io::Result<()> {
    let server_address = WsServer::bind_address_from_env();
    let server = WsServer::bind(&server_address)?;
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments.iter().any(|argument| argument == "--serve") {
        if arguments.len() != 1 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "the --serve option cannot be combined with other arguments",
            ));
        }
        println!("Prana-Grid telemetry server listening on http://{server_address}");
        return server.run();
    }
    if arguments.iter().any(|argument| argument == "--simulate") {
        if arguments.len() != 1 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "the --simulate option cannot be combined with other arguments",
            ));
        }
        println!(
            "Prana-Grid dashboard and 50 Hz telemetry simulator listening on http://{server_address}"
        );
        return server.run_with_simulation();
    }
    if arguments.iter().any(|argument| argument == "--chaos") {
        if arguments.len() != 1 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "the --chaos option cannot be combined with other arguments",
            ));
        }
        println!(
            "Prana-Grid chaos telemetry (40% random packet loss) listening on http://{server_address}"
        );
        return server.run_with_chaos();
    }
    if !arguments.is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "unknown argument; supported options: --serve, --simulate, --chaos",
        ));
    }
    let client_address =
        SocketAddr::new(Ipv4Addr::LOCALHOST.into(), server.local_addr()?.port()).to_string();
    let initial_occupancy = server.index_occupancy()?;
    let server_thread = thread::spawn(move || server.run());

    run_stress_clients(&client_address)?;
    verify_health(initial_occupancy, &client_address)?;
    drop(server_thread);

    println!(
        "WebSocket stress test passed: {} valid and {} corrupted frames across {CLIENT_COUNT} clients.",
        CLIENT_COUNT as u64 * VALID_FRAMES_PER_CLIENT,
        CLIENT_COUNT as u64 * (VALID_FRAMES_PER_CLIENT / CORRUPT_INTERVAL)
    );
    Ok(())
}

fn run_stress_clients(server_address: &str) -> io::Result<()> {
    let mut clients = Vec::with_capacity(CLIENT_COUNT as usize);
    for client_id in 1..=CLIENT_COUNT {
        let server_address = server_address.to_owned();
        clients.push(thread::spawn(move || {
            run_client(client_id, VALID_FRAMES_PER_CLIENT, &server_address)
        }));
    }

    for client in clients {
        client
            .join()
            .map_err(|_| io::Error::other("stress-test client panicked"))??;
    }
    Ok(())
}

fn run_client(client_id: u32, frame_count: u64, server_address: &str) -> io::Result<()> {
    let start_timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| io::Error::other(format!("system clock is before UNIX epoch: {error}")))?
        .as_millis() as u64;
    let mut stream = TcpStream::connect(server_address)?;
    write!(
        stream,
        "GET / HTTP/1.1\r\nHost: {server_address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    )?;
    let response = read_until_headers_end(&mut stream)?;
    let response = std::str::from_utf8(&response).map_err(|_| {
        io::Error::new(
            ErrorKind::InvalidData,
            "invalid WebSocket handshake response",
        )
    })?;
    if !response.starts_with("HTTP/1.1 101 Switching Protocols\r\n")
        || !response.contains(&format!(
            "Sec-WebSocket-Accept: {}\r\n",
            websocket_accept("dGhlIHNhbXBsZSBub25jZQ==")
        ))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "server returned an invalid WebSocket handshake",
        ));
    }

    let mut mask_sequence = 0_u32;
    for sequence in 0..frame_count {
        let frame = SensorFrame::new(
            client_id,
            start_timestamp.saturating_add(sequence),
            3_300,
            125,
        );
        let bytes = frame.to_bytes();
        send_masked_frame(&mut stream, 0x2, true, &bytes, mask_sequence)?;
        mask_sequence = mask_sequence.wrapping_add(1);
        verify_acknowledgement(&mut stream, client_id, 0)?;

        if sequence % CORRUPT_INTERVAL == 0 {
            let mut corrupted = bytes;
            corrupted[23] ^= 0x01;
            send_masked_frame(&mut stream, 0x2, true, &corrupted, mask_sequence)?;
            mask_sequence = mask_sequence.wrapping_add(1);
            verify_acknowledgement(&mut stream, client_id, 1)?;
        }
    }

    stream.write_all(&[0x88, 0x80, 1, 2, 3, 4])?;
    stream.flush()
}

fn send_masked_frame(
    stream: &mut TcpStream,
    opcode: u8,
    fin: bool,
    payload: &[u8],
    mask_sequence: u32,
) -> io::Result<()> {
    let mut header = vec![(if fin { 0x80 } else { 0 }) | opcode];
    match payload.len() {
        length @ 0..=125 => header.push(0x80 | length as u8),
        length @ 126..=65_535 => {
            header.push(0x80 | 126);
            header.extend_from_slice(&(length as u16).to_be_bytes());
        }
        length => {
            header.push(0x80 | 127);
            header.extend_from_slice(&(length as u64).to_be_bytes());
        }
    }
    let mask = mask_sequence.to_be_bytes();
    header.extend_from_slice(&mask);
    stream.write_all(&header)?;
    let masked: Vec<u8> = payload
        .iter()
        .enumerate()
        .map(|(index, byte)| byte ^ mask[index % mask.len()])
        .collect();
    stream.write_all(&masked)?;
    stream.flush()
}

fn verify_acknowledgement(
    stream: &mut TcpStream,
    expected_device_id: u32,
    expected_status: u16,
) -> io::Result<()> {
    let mut header = [0_u8; 2];
    stream.read_exact(&mut header)?;
    if header[0] != 0x82 || header[1] & 0x80 != 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "server returned an invalid acknowledgement frame",
        ));
    }
    let mut acknowledgement = [0_u8; 8];
    match header[1] & 0x7F {
        8 => stream.read_exact(&mut acknowledgement)?,
        126 => {
            let mut length = [0; 2];
            stream.read_exact(&mut length)?;
            if u16::from_be_bytes(length) != 8 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "server returned an invalid acknowledgement length",
                ));
            }
            stream.read_exact(&mut acknowledgement)?;
        }
        _ => {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "server returned an invalid acknowledgement length",
            ));
        }
    }

    let device_id = u32::from_be_bytes(acknowledgement[2..6].try_into().unwrap());
    let status = u16::from_be_bytes(acknowledgement[6..8].try_into().unwrap());
    if acknowledgement[0..2] != [0xAC, 0x01]
        || device_id != expected_device_id
        || status != expected_status
    {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "server acknowledgement did not match the sensor frame",
        ));
    }
    Ok(())
}

fn read_until_headers_end(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut byte = [0_u8; 1];
    while bytes.len() < 16 * 1024 {
        match stream.read(&mut byte)? {
            0 => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "incomplete HTTP response",
                ));
            }
            _ => bytes.push(byte[0]),
        }
        if bytes.ends_with(b"\r\n\r\n") {
            return Ok(bytes);
        }
    }
    Err(io::Error::new(
        ErrorKind::InvalidData,
        "HTTP response headers exceed the configured limit",
    ))
}

fn verify_health(initial_occupancy: usize, server_address: &str) -> io::Result<()> {
    let mut stream = TcpStream::connect(server_address)?;
    write!(
        stream,
        "GET /health HTTP/1.1\r\nHost: {server_address}\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response)?;
    let response = std::str::from_utf8(&response)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "health response is not UTF-8"))?;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "malformed health response"))?;
    if !headers.starts_with("HTTP/1.1 200 OK\r\n") {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "health endpoint returned a non-success status",
        ));
    }

    let expected_frames = u64::from(CLIENT_COUNT) * VALID_FRAMES_PER_CLIENT;
    let expected_corrupt = expected_frames / CORRUPT_INTERVAL;
    let expected_committed =
        expected_frames - u64::from(CLIENT_COUNT) * JITTER_WINDOW_FRAMES as u64;
    let expected_occupancy =
        (initial_occupancy + expected_committed as usize).min(MAX_INDEX_ENTRIES);
    let total = json_integer(body, "total_frames_ingested")?;
    let corrupted = json_integer(body, "corrupted_frames_dropped")?;
    let occupancy = json_integer(body, "index_occupancy")?;
    if total != expected_frames
        || corrupted != expected_corrupt
        || occupancy != expected_occupancy as u64
    {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "unexpected health metrics: total={total}, corrupted={corrupted}, occupancy={occupancy}"
            ),
        ));
    }
    Ok(())
}

fn json_integer(body: &str, key: &str) -> io::Result<u64> {
    let field = format!("\"{key}\":");
    let value = body
        .split_once(&field)
        .map(|(_, value)| value)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "health metric is missing"))?;
    let digits: String = value.chars().take_while(char::is_ascii_digit).collect();
    digits
        .parse()
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "health metric is not an integer"))
}
