mod index;
mod protocol;
mod wal;

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::mem::size_of;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use index::{IndexEntry, MAX_INDEX_ENTRIES};
use protocol::{SENSOR_FRAME_SIZE, SensorFrame};
use wal::WalEngine;

const WRITE_COUNT: u32 = 50_000;
const THREAD_COUNT: u32 = 4;
const WAL_PATH: &str = "data/prana.wal";

fn main() -> io::Result<()> {
    let wal = WalEngine::open()?;
    let baseline = scan_wal()?;
    let shared_wal = Arc::new(Mutex::new(wal));
    let start = Instant::now();
    let mut workers = Vec::with_capacity(THREAD_COUNT as usize);
    let writes_per_thread = WRITE_COUNT / THREAD_COUNT;

    for worker_id in 0..THREAD_COUNT {
        let shared_wal = Arc::clone(&shared_wal);
        workers.push(thread::spawn(move || -> io::Result<()> {
            for sequence in 0..writes_per_thread {
                let frame = SensorFrame::new(
                    worker_id + 1,
                    u64::from(sequence),
                    3_300 + worker_id,
                    100 + sequence % 500,
                );
                let mut wal = shared_wal
                    .lock()
                    .map_err(|_| io::Error::other("WAL mutex poisoned"))?;
                wal.append_frame(&frame)?;
            }
            Ok(())
        }));
    }

    for worker in workers {
        worker
            .join()
            .map_err(|_| io::Error::other("writer thread panicked"))??;
    }

    {
        let mut wal = shared_wal
            .lock()
            .map_err(|_| io::Error::other("WAL mutex poisoned"))?;
        wal.flush()?;
        if wal.index().len() > MAX_INDEX_ENTRIES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bounded index exceeded its configured capacity",
            ));
        }
        for worker_id in 0..THREAD_COUNT {
            let timestamp = u64::from(writes_per_thread - 1);
            let offset = wal.index().get(worker_id + 1, timestamp).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "new frame missing from index")
            })?;
            verify_indexed_frame(offset, worker_id + 1, timestamp)?;
        }
    }
    let elapsed = start.elapsed();
    drop(shared_wal);

    let final_scan = scan_wal()?;
    if final_scan.valid != baseline.valid + u64::from(WRITE_COUNT)
        || final_scan.corrupt != baseline.corrupt
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "WAL verification failed: valid {} -> {}, corrupt {} -> {}",
                baseline.valid, final_scan.valid, baseline.corrupt, final_scan.corrupt
            ),
        ));
    }

    println!("Appended and CRC-verified {WRITE_COUNT} frames across {THREAD_COUNT} threads.");
    println!("Elapsed: {:.3?}", elapsed);
    match peak_memory_bytes() {
        Some(bytes) => println!("Peak process memory: {:.2} MiB", bytes as f64 / 1_048_576.0),
        None => {
            let estimate = MAX_INDEX_ENTRIES * size_of::<IndexEntry>()
                + 8 * 1024
                + THREAD_COUNT as usize * size_of::<thread::JoinHandle<()>>();
            println!(
                "Estimated peak tracked memory: {:.2} MiB (index, WAL buffer, thread handles)",
                estimate as f64 / 1_048_576.0
            );
        }
    }
    Ok(())
}

struct WalScan {
    valid: u64,
    corrupt: u64,
}

fn scan_wal() -> io::Result<WalScan> {
    let mut file = File::open(WAL_PATH)?;
    let mut bytes = [0; SENSOR_FRAME_SIZE];
    let mut valid = 0;
    let mut corrupt = 0;
    loop {
        match file.read_exact(&mut bytes) {
            Ok(()) => {
                if SensorFrame::from_bytes(&bytes).is_ok() {
                    valid += 1;
                } else {
                    corrupt += 1;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error),
        }
    }
    Ok(WalScan { valid, corrupt })
}

fn verify_indexed_frame(offset: u64, device_id: u32, timestamp_ms: u64) -> io::Result<()> {
    let mut file = File::open(WAL_PATH)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = [0; SENSOR_FRAME_SIZE];
    file.read_exact(&mut bytes)?;
    let frame = SensorFrame::from_bytes(&bytes)
        .map_err(|message| io::Error::new(io::ErrorKind::InvalidData, message))?;
    if frame.device_id != device_id || frame.timestamp_ms != timestamp_ms {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "index offset points to a different sensor frame",
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn peak_memory_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let high_water_kib = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?;
    Some(high_water_kib * 1024)
}

#[cfg(windows)]
fn peak_memory_bytes() -> Option<u64> {
    use std::ffi::c_void;

    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
    }
    #[link(name = "psapi")]
    unsafe extern "system" {
        fn GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCounters,
            size: u32,
        ) -> i32;
    }

    let mut counters = ProcessMemoryCounters {
        cb: size_of::<ProcessMemoryCounters>() as u32,
        page_fault_count: 0,
        peak_working_set_size: 0,
        working_set_size: 0,
        quota_peak_paged_pool_usage: 0,
        quota_paged_pool_usage: 0,
        quota_peak_non_paged_pool_usage: 0,
        quota_non_paged_pool_usage: 0,
        pagefile_usage: 0,
        peak_pagefile_usage: 0,
    };
    let succeeded = unsafe {
        GetProcessMemoryInfo(
            GetCurrentProcess(),
            &mut counters,
            size_of::<ProcessMemoryCounters>() as u32,
        )
    };
    (succeeded != 0).then_some(counters.peak_working_set_size as u64)
}

#[cfg(not(any(target_os = "linux", windows)))]
fn peak_memory_bytes() -> Option<u64> {
    None
}
