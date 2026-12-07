pub const SENSOR_FRAME_SIZE: usize = 24;
const CHECKSUM_INPUT_SIZE: usize = SENSOR_FRAME_SIZE - size_of::<u32>();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SensorFrame {
    pub device_id: u32,
    pub timestamp_ms: u64,
    pub voltage_mv: u32,
    pub current_ma: u32,
    pub crc32: u32,
}

impl SensorFrame {
    pub fn new(device_id: u32, timestamp_ms: u64, voltage_mv: u32, current_ma: u32) -> Self {
        let mut frame = Self {
            device_id,
            timestamp_ms,
            voltage_mv,
            current_ma,
            crc32: 0,
        };
        frame.crc32 = crc32(&frame.payload_bytes());
        frame
    }

    #[allow(clippy::wrong_self_convention)]
    pub fn to_bytes(&self) -> [u8; SENSOR_FRAME_SIZE] {
        let mut bytes = [0; SENSOR_FRAME_SIZE];
        bytes[0..4].copy_from_slice(&self.device_id.to_be_bytes());
        bytes[4..12].copy_from_slice(&self.timestamp_ms.to_be_bytes());
        bytes[12..16].copy_from_slice(&self.voltage_mv.to_be_bytes());
        bytes[16..20].copy_from_slice(&self.current_ma.to_be_bytes());
        bytes[20..24].copy_from_slice(&self.crc32.to_be_bytes());
        bytes
    }

    pub fn from_bytes(buf: &[u8; SENSOR_FRAME_SIZE]) -> Result<Self, &'static str> {
        let frame = Self {
            device_id: u32::from_be_bytes(buf[0..4].try_into().unwrap()),
            timestamp_ms: u64::from_be_bytes(buf[4..12].try_into().unwrap()),
            voltage_mv: u32::from_be_bytes(buf[12..16].try_into().unwrap()),
            current_ma: u32::from_be_bytes(buf[16..20].try_into().unwrap()),
            crc32: u32::from_be_bytes(buf[20..24].try_into().unwrap()),
        };

        if crc32(&buf[..CHECKSUM_INPUT_SIZE]) != frame.crc32 {
            return Err("sensor frame CRC32 mismatch");
        }
        Ok(frame)
    }

    fn payload_bytes(&self) -> [u8; CHECKSUM_INPUT_SIZE] {
        let mut bytes = [0; CHECKSUM_INPUT_SIZE];
        bytes[0..4].copy_from_slice(&self.device_id.to_be_bytes());
        bytes[4..12].copy_from_slice(&self.timestamp_ms.to_be_bytes());
        bytes[12..16].copy_from_slice(&self.voltage_mv.to_be_bytes());
        bytes[16..20].copy_from_slice(&self.current_ma.to_be_bytes());
        bytes
    }
}

pub fn crc32(bytes: &[u8]) -> u32 {
    let mut checksum = !0_u32;
    for &byte in bytes {
        checksum ^= u32::from(byte);
        for _ in 0..8 {
            let mask = 0_u32.wrapping_sub(checksum & 1);
            checksum = (checksum >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !checksum
}

#[cfg(test)]
mod tests {
    use super::{SensorFrame, crc32};

    #[test]
    fn uses_ieee_crc32() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn round_trips_and_rejects_corruption() {
        let frame = SensorFrame::new(7, 1_700_000_000_123, 3_300, 125);
        let bytes = frame.to_bytes();
        assert_eq!(SensorFrame::from_bytes(&bytes), Ok(frame));

        let mut corrupted = bytes;
        corrupted[12] ^= 0x01;
        assert!(SensorFrame::from_bytes(&corrupted).is_err());
    }
}
