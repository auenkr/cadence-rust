use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;

use crate::codec::invalid;

const MAGIC: [u8; 8] = *b"shard-v1";
const FRAME: [u8; 4] = *b"jr01";
const BLOCK: usize = 4096;
const MAX_FRAME: usize = 64 * 1024;
const HEADER: usize = 16;
const FOOTER: usize = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt(pub u64);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum IoFault {
    Normal,
    KnownUnwritten,
    ShortThenResume,
    ShortUnknown,
    FullUnknown,
}

#[derive(Debug, PartialEq, Eq)]
pub enum WriteError {
    Unwritten,
    Unknown,
}

pub struct Journal {
    file: File,
    buffer: Vec<u8>,
    end: u64,
    capacity: u64,
    stopped: bool,
}

fn open(path: &Path, new: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(new)
        .custom_flags(libc::O_DSYNC)
        .open(path)?;
    // SAFETY: flock operates on the live descriptor and retains no pointer.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

impl Journal {
    pub fn create(path: &Path, epoch: i64, capacity: u64) -> io::Result<Self> {
        // Initialization uses a separate buffered descriptor. Keep the lock on
        // the data-sync descriptor through initialization and owner lifetime.
        let file = open(path, true)?;
        let mut initial = OpenOptions::new().write(true).open(path)?;
        if capacity != 0 {
            let chunk = vec![0; 1024 * 1024];
            assert!(capacity.is_multiple_of(chunk.len() as u64));
            // posix_fallocate alone leaves unwritten extents. Convert all
            // blocks into initialized data before entering the timed loop.
            // SAFETY: the live descriptor accepts a nonnegative offset/length.
            let result = unsafe { libc::posix_fallocate(initial.as_raw_fd(), 0, capacity as i64) };
            if result != 0 {
                return Err(io::Error::from_raw_os_error(result));
            }
            for _ in 0..capacity / chunk.len() as u64 {
                initial.write_all(&chunk)?;
            }
            initial.seek(SeekFrom::Start(0))?;
        }
        let mut header = [0; BLOCK];
        header[..8].copy_from_slice(&MAGIC);
        header[8..16].copy_from_slice(&epoch.to_le_bytes());
        header[16..24].copy_from_slice(&capacity.to_le_bytes());
        initial.write_all(&header)?;
        initial.sync_all()?;
        File::open(path.parent().unwrap())?.sync_all()?;
        Ok(Self::new(file, capacity))
    }

    fn new(file: File, capacity: u64) -> Self {
        Self {
            file,
            capacity,
            buffer: Vec::with_capacity(MAX_FRAME),
            end: BLOCK as u64,
            stopped: false,
        }
    }

    pub fn reopen(
        path: &Path,
        mut replay: impl FnMut(i64, Receipt, &[u8]) -> io::Result<()>,
    ) -> io::Result<(Self, i64)> {
        let file = open(path, false)?;
        let mut header = [0; BLOCK];
        file.read_exact_at(&mut header, 0)?;
        if header[..8] != MAGIC {
            return Err(invalid("journal header"));
        }
        let epoch = i64::from_le_bytes(header[8..16].try_into().unwrap());
        let capacity = u64::from_le_bytes(header[16..24].try_into().unwrap());
        let length = file.metadata()?.len();
        if capacity != 0 && capacity != length {
            return Err(invalid("extent length"));
        }
        let mut journal = Self::new(file, capacity);
        while journal.end < length {
            let mut first = [0; HEADER];
            let available = usize::try_from((length - journal.end).min(HEADER as u64)).unwrap();
            journal.file.read_exact_at(&mut first[..available], journal.end)?;
            if first == [0; HEADER] {
                // A run of zeroes marks the unconsumed area of the extent.
                break;
            }
            if first[..4] != FRAME {
                if FRAME.starts_with(&first[..available]) {
                    journal.repair_tail(BLOCK)?;
                    break;
                }
                return Err(invalid("frame magic"));
            }
            let payload = u32::from_le_bytes(first[4..8].try_into().unwrap()) as usize;
            let offset = u64::from_le_bytes(first[8..16].try_into().unwrap());
            let size = frame_size(payload);
            if offset != journal.end || size > MAX_FRAME {
                return Err(invalid("frame position or size"));
            }
            if journal.end + size as u64 > length {
                journal.repair_tail(size)?;
                break;
            }
            journal.buffer.resize(size, 0);
            journal.file.read_exact_at(&mut journal.buffer, journal.end)?;
            let footer = size - FOOTER;
            let sealed_at = u64::from_le_bytes(journal.buffer[footer + 4..].try_into().unwrap());
            if sealed_at == 0 {
                // Refuse to silently discard a detectable subsequent frame.
                let mut next = [0; 4];
                if journal.end + size as u64 + 4 <= length {
                    journal.file.read_exact_at(&mut next, journal.end + size as u64)?;
                }
                if next != [0; 4] {
                    return Err(invalid("unsealed interior frame"));
                }
                journal.repair_tail(size)?;
                break;
            }
            let checksum = u32::from_le_bytes(journal.buffer[footer..footer + 4].try_into().unwrap());
            if sealed_at != offset || checksum != crc32fast::hash(&journal.buffer[..HEADER + payload]) {
                return Err(invalid("sealed frame checksum or position"));
            }
            replay(epoch, Receipt(offset), &journal.buffer[HEADER..HEADER + payload])?;
            journal.end += size as u64;
        }
        Ok((journal, epoch))
    }

    fn repair_tail(&self, size: usize) -> io::Result<()> {
        if self.capacity == 0 {
            self.file.set_len(self.end)?;
            self.file.sync_all()
        } else {
            self.file.write_all_at(&vec![0; size], self.end)
        }
    }

    pub fn write(&mut self, data: &[u8], fault: IoFault) -> Result<Receipt, WriteError> {
        if self.stopped {
            return Err(WriteError::Unknown);
        }
        let size = frame_size(data.len());
        if fault == IoFault::KnownUnwritten
            || size > MAX_FRAME
            || (self.capacity != 0 && self.end + size as u64 > self.capacity)
        {
            return Err(WriteError::Unwritten);
        }
        self.buffer.clear();
        self.buffer.extend_from_slice(&FRAME);
        self.buffer.extend_from_slice(&(data.len() as u32).to_le_bytes());
        self.buffer.extend_from_slice(&self.end.to_le_bytes());
        self.buffer.extend_from_slice(data);
        let checksum = crc32fast::hash(&self.buffer);
        self.buffer.resize(size - FOOTER, 0);
        self.buffer.extend_from_slice(&checksum.to_le_bytes());
        self.buffer.extend_from_slice(&self.end.to_le_bytes());

        let result = if matches!(fault, IoFault::ShortThenResume | IoFault::ShortUnknown) {
            self.file.write_all_at(&self.buffer[..137], self.end).and_then(|()| {
                if fault == IoFault::ShortUnknown {
                    Err(io::Error::other("unknown after writing 137 bytes"))
                } else {
                    self.file.write_all_at(&self.buffer[137..], self.end + 137)
                }
            })
        } else {
            self.file.write_all_at(&self.buffer, self.end)
        };
        if result.is_err() || fault == IoFault::FullUnknown {
            // Any syscall failure after submission is conservatively unknown.
            self.stopped = true;
            return Err(WriteError::Unknown);
        }
        let receipt = Receipt(self.end);
        self.end += size as u64;
        Ok(receipt)
    }

    pub fn read(&self, receipt: Receipt) -> io::Result<Vec<u8>> {
        if receipt.0 >= self.end {
            return Err(io::Error::new(ErrorKind::NotFound, "receipt not acknowledged"));
        }
        let mut header = [0; HEADER];
        self.file.read_exact_at(&mut header, receipt.0)?;
        let len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
        if header[..4] != FRAME || frame_size(len) > MAX_FRAME {
            return Err(invalid("receipt header"));
        }
        let frame = read_frame(&self.file, receipt.0, len)?;
        Ok(frame)
    }

    pub fn stopped(&self) -> bool {
        self.stopped
    }

    pub fn end(&self) -> u64 {
        self.end
    }
}

fn frame_size(payload: usize) -> usize {
    (HEADER + payload + FOOTER).next_multiple_of(BLOCK)
}

fn read_frame(file: &File, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut frame = vec![0; len];
    file.read_exact_at(&mut frame, offset + HEADER as u64)?;
    Ok(frame)
}
