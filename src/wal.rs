use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Seek, Write};
use std::path::Path;

use crate::index::BoundedIndex;
use crate::protocol::{SENSOR_FRAME_SIZE, SensorFrame};

const WAL_PATH: &str = "data/prana.wal";

pub struct WalEngine {
    writer: BufWriter<File>,
    index: BoundedIndex,
    next_offset: u64,
}

impl WalEngine {
    pub fn open() -> io::Result<Self> {
        Self::open_path(WAL_PATH)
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
        let mut bytes = [0; SENSOR_FRAME_SIZE];
        let mut offset = 0_u64;
        while offset < complete_len {
            reader.read_exact(&mut bytes)?;
            if let Ok(frame) = SensorFrame::from_bytes(&bytes) {
                index.insert(frame.device_id, frame.timestamp_ms, offset);
            }
            offset += SENSOR_FRAME_SIZE as u64;
        }

        drop(reader);
        drop(file);
        let append_file = OpenOptions::new().append(true).read(true).open(path)?;
        let writer = BufWriter::new(append_file);
        Ok(Self {
            writer,
            index,
            next_offset: complete_len,
        })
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
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::protocol::SensorFrame;

    use super::WalEngine;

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
