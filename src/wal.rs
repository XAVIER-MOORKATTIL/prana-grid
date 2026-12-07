use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Seek, Write};
use std::path::Path;

use crate::index::BoundedIndex;
use crate::protocol::{SENSOR_FRAME_SIZE, SensorFrame};

const WAL_PATH: &str = "data/prana.wal";
pub const JITTER_WINDOW_FRAMES: usize = 64;
const MAX_JITTER_DEVICES: usize = 4_096;

pub struct WalEngine {
    writer: BufWriter<File>,
    index: BoundedIndex,
    next_offset: u64,
    jitter_buffers: HashMap<u32, DeviceJitterBuffer>,
    next_arrival_order: u64,
    out_of_order_recovered: u64,
    sequence_gaps_detected: u64,
}

#[derive(Default)]
struct DeviceJitterBuffer {
    pending: BTreeMap<(u64, u64), BufferedFrame>,
    latest_timestamp: Option<u64>,
    last_committed_timestamp: Option<u64>,
}

struct BufferedFrame {
    frame: SensorFrame,
    arrived_out_of_order: bool,
}

impl WalEngine {
    pub fn open() -> io::Result<Self> {
        match std::env::var_os("PRANA_GRID_WAL_PATH") {
            Some(path) => Self::open_path(path),
            None => Self::open_path(WAL_PATH),
        }
    }

    pub fn open_path(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        let file_len = file.metadata()?.len();
        let complete_len = file_len - file_len % SENSOR_FRAME_SIZE as u64;
        if complete_len != file_len {
            file.set_len(complete_len)?;
        }

        file.rewind()?;
        let mut reader = BufReader::new(file.try_clone()?);
        let mut index = BoundedIndex::new();
        let mut last_timestamps = HashMap::new();
        let mut bytes = [0; SENSOR_FRAME_SIZE];
        let mut offset = 0_u64;
        while offset < complete_len {
            reader.read_exact(&mut bytes)?;
            if let Ok(frame) = SensorFrame::from_bytes(&bytes) {
                if !last_timestamps.contains_key(&frame.device_id)
                    && last_timestamps.len() == MAX_JITTER_DEVICES
                {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "WAL contains more devices than the jitter state limit",
                    ));
                }
                index.insert(frame.device_id, frame.timestamp_ms, offset);
                last_timestamps.insert(frame.device_id, frame.timestamp_ms);
            }
            offset += SENSOR_FRAME_SIZE as u64;
        }

        drop(reader);
        drop(file);
        let append_file = OpenOptions::new().append(true).read(true).open(path)?;
        let writer = BufWriter::new(append_file);
        let jitter_buffers = last_timestamps
            .into_iter()
            .map(|(device_id, timestamp_ms)| {
                (
                    device_id,
                    DeviceJitterBuffer {
                        latest_timestamp: Some(timestamp_ms),
                        last_committed_timestamp: Some(timestamp_ms),
                        ..DeviceJitterBuffer::default()
                    },
                )
            })
            .collect();
        Ok(Self {
            writer,
            index,
            next_offset: complete_len,
            jitter_buffers,
            next_arrival_order: 0,
            out_of_order_recovered: 0,
            sequence_gaps_detected: 0,
        })
    }

    pub fn queue_frame(&mut self, frame: &SensorFrame) -> io::Result<Option<(SensorFrame, u64)>> {
        let bytes = frame.to_bytes();
        SensorFrame::from_bytes(&bytes)
            .map_err(|message| io::Error::new(ErrorKind::InvalidData, message))?;

        if !self.jitter_buffers.contains_key(&frame.device_id)
            && self.jitter_buffers.len() == MAX_JITTER_DEVICES
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "jitter buffer device limit reached",
            ));
        }
        let buffer = self.jitter_buffers.entry(frame.device_id).or_default();
        if buffer
            .last_committed_timestamp
            .is_some_and(|last| frame.timestamp_ms < last)
        {
            return Ok(None);
        }

        let arrived_out_of_order = buffer
            .latest_timestamp
            .is_some_and(|latest| frame.timestamp_ms < latest);
        buffer.latest_timestamp = Some(
            buffer
                .latest_timestamp
                .map_or(frame.timestamp_ms, |latest| latest.max(frame.timestamp_ms)),
        );
        buffer.pending.insert(
            (frame.timestamp_ms, self.next_arrival_order),
            BufferedFrame {
                frame: *frame,
                arrived_out_of_order,
            },
        );
        self.next_arrival_order = self.next_arrival_order.wrapping_add(1);

        if buffer.pending.len() <= JITTER_WINDOW_FRAMES {
            return Ok(None);
        }

        let ((timestamp_ms, _), buffered) = buffer.pending.pop_first().ok_or_else(|| {
            io::Error::other("jitter buffer was unexpectedly empty after reaching capacity")
        })?;
        if let Some(previous_timestamp) = buffer.last_committed_timestamp {
            self.sequence_gaps_detected = self
                .sequence_gaps_detected
                .saturating_add(timestamp_ms.saturating_sub(previous_timestamp.saturating_add(1)));
        }
        buffer.last_committed_timestamp = Some(timestamp_ms);
        if buffered.arrived_out_of_order {
            self.out_of_order_recovered = self.out_of_order_recovered.saturating_add(1);
        }
        let committed_frame = buffered.frame;
        let offset = self.append_frame(&committed_frame)?;
        Ok(Some((committed_frame, offset)))
    }

    pub fn append_frame(&mut self, frame: &SensorFrame) -> io::Result<u64> {
        let bytes = frame.to_bytes();
        SensorFrame::from_bytes(&bytes)
            .map_err(|message| io::Error::new(ErrorKind::InvalidData, message))?;

        let offset = self.next_offset;
        self.writer.write_all(&bytes)?;
        self.next_offset += SENSOR_FRAME_SIZE as u64;
        self.index
            .insert(frame.device_id, frame.timestamp_ms, offset);
        Ok(offset)
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }

    pub fn index(&self) -> &BoundedIndex {
        &self.index
    }

    pub fn out_of_order_recovered(&self) -> u64 {
        self.out_of_order_recovered
    }

    pub fn sequence_gaps_detected(&self) -> u64 {
        self.sequence_gaps_detected
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::protocol::SensorFrame;

    use super::{MAX_JITTER_DEVICES, WalEngine};

    #[test]
    fn caps_per_device_jitter_state() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("prana-device-limit-{unique}"));
        let path = directory.join("test.wal");
        fs::create_dir_all(&directory).unwrap();
        let mut wal = WalEngine::open_path(&path).unwrap();

        for device_id in 0..MAX_JITTER_DEVICES as u32 {
            wal.queue_frame(&SensorFrame::new(device_id, 0, 3300, 100))
                .unwrap();
        }

        let error = wal
            .queue_frame(&SensorFrame::new(MAX_JITTER_DEVICES as u32, 0, 3300, 100))
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn reorders_frames_within_the_jitter_window_before_wal_commit() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("prana-jitter-{unique}"));
        let path = directory.join("test.wal");
        fs::create_dir_all(&directory).unwrap();
        let mut wal = WalEngine::open_path(&path).unwrap();

        for timestamp in (0..100).map(|timestamp| match timestamp {
            20 => 21,
            21 => 20,
            timestamp => timestamp,
        }) {
            wal.queue_frame(&SensorFrame::new(1, timestamp, 3300, 100))
                .unwrap();
        }

        assert_eq!(wal.index().get(1, 20), Some(20 * 24));
        assert_eq!(wal.index().get(1, 21), Some(21 * 24));
        assert_eq!(wal.out_of_order_recovered(), 1);
        wal.flush().unwrap();
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn counts_missing_timestamps_when_the_window_releases_frames() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("prana-gaps-{unique}"));
        let path = directory.join("test.wal");
        fs::create_dir_all(&directory).unwrap();
        let mut wal = WalEngine::open_path(&path).unwrap();

        for timestamp in (0..100).filter(|timestamp| *timestamp != 12) {
            wal.queue_frame(&SensorFrame::new(1, timestamp, 3300, 100))
                .unwrap();
        }

        assert_eq!(wal.sequence_gaps_detected(), 1);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn recovers_valid_frames_and_skips_corrupt_frames() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("prana-wal-{unique}"));
        let path = directory.join("test.wal");
        let valid = SensorFrame::new(5, 10, 3300, 100).to_bytes();
        let mut corrupt = SensorFrame::new(5, 11, 3300, 100).to_bytes();
        corrupt[0] ^= 1;

        fs::create_dir_all(&directory).unwrap();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .unwrap();
        file.write_all(&valid).unwrap();
        file.write_all(&corrupt).unwrap();
        file.write_all(&[1, 2, 3]).unwrap();
        drop(file);

        let mut wal = WalEngine::open_path(&path).unwrap();
        assert_eq!(wal.index().len(), 1);
        assert_eq!(wal.index().get(5, 10), Some(0));
        assert_eq!(fs::metadata(&path).unwrap().len(), 48);

        let appended = SensorFrame::new(5, 12, 3300, 100);
        assert_eq!(wal.append_frame(&appended).unwrap(), 48);
        wal.flush().unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), 72);

        fs::remove_dir_all(directory).unwrap();
    }
}
