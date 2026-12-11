use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;

use crate::codec::invalid;
use crate::direct::DirectWrites;

const MAGIC: [u8; 8] = *b"shard-v1";
const DIRECT_MAGIC: [u8; 8] = *b"shard-v3";
const SHORT_MAGIC: [u8; 8] = *b"shard-v2";
const FRAME: [u8; 4] = *b"jr01";
pub const BLOCK: usize = 4096;
pub const MAX_FRAME: usize = 64 * 1024;
const HEADER: usize = 16;
const FOOTER: usize = 12;
const SEAL: [u8; 8] = [0xa7; 8];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt(pub u64);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum IoFault {
    Normal,
    KnownUnwritten,
    ShortThenResume,
    ShortKnownUnwritten,
    ShortUnknown,
    FullUnknown,
}

#[derive(Debug, PartialEq, Eq)]
pub enum WriteError {
    Unwritten,
    Unknown,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    Padded,
    Short,
    Direct,
}

impl Layout {
    fn write_len(self, payload: usize) -> usize {
        match self {
            Self::Padded | Self::Direct => frame_size(payload),
            Self::Short => HEADER + payload + FOOTER,
        }
    }
}

pub struct Journal {
    layout: Layout,
    file: File,
    direct: Option<DirectWrites>,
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
    pub fn create(path: &Path, epoch: i64, capacity: u64, layout: Layout) -> io::Result<Self> {
        assert!(capacity != 0 || layout == Layout::Padded);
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
        header[..8].copy_from_slice(match layout {
            Layout::Padded => &MAGIC,
            Layout::Short => &SHORT_MAGIC,
            Layout::Direct => &DIRECT_MAGIC,
        });
        header[8..16].copy_from_slice(&epoch.to_le_bytes());
        header[16..24].copy_from_slice(&capacity.to_le_bytes());
        initial.write_all(&header)?;
        initial.sync_all()?;
        File::open(path.parent().unwrap())?.sync_all()?;
        drop(initial);
        Self::new(path, file, capacity, layout)
    }

    fn new(path: &Path, file: File, capacity: u64, layout: Layout) -> io::Result<Self> {
        let direct = (layout == Layout::Direct)
            .then(|| DirectWrites::open(path, &file))
            .transpose()?;
        Ok(Self {
            layout,
            file,
            direct,
            capacity,
            buffer: Vec::with_capacity(MAX_FRAME),
            end: BLOCK as u64,
            stopped: false,
        })
    }

    pub fn reopen(
        path: &Path,
        mut replay: impl FnMut(i64, Receipt, &[u8]) -> io::Result<()>,
    ) -> io::Result<(Self, i64)> {
        let file = open(path, false)?;
        let mut header = [0; BLOCK];
        file.read_exact_at(&mut header, 0)?;
        let layout = match header[..8].try_into().unwrap() {
            MAGIC => Layout::Padded,
            SHORT_MAGIC => Layout::Short,
            DIRECT_MAGIC => Layout::Direct,
            _ => return Err(invalid("journal header")),
        };
        let epoch = i64::from_le_bytes(header[8..16].try_into().unwrap());
        let capacity = u64::from_le_bytes(header[16..24].try_into().unwrap());
        let length = file.metadata()?.len();
        if (capacity != 0 && capacity != length) || (layout != Layout::Padded && capacity == 0) {
            return Err(invalid("extent length"));
        }
        let mut journal = Self::new(path, file, capacity, layout)?;
        while journal.end < length {
            let mut first = [0; HEADER];
            let available = usize::try_from((length - journal.end).min(HEADER as u64)).unwrap();
            journal
                .file
                .read_exact_at(&mut first[..available], journal.end)?;
            if first == [0; HEADER] {
                // A run of zeroes marks the unconsumed area of the extent.
                break;
            }
            let payload = u32::from_le_bytes(first[4..8].try_into().unwrap()) as usize;
            let offset = u64::from_le_bytes(first[8..16].try_into().unwrap());
            let size = frame_size(payload);
            if first[..4] != FRAME || offset != journal.end || size > MAX_FRAME {
                if journal.incomplete_header(&first, length)? {
                    journal.repair_tail(BLOCK)?;
                    break;
                }
                return Err(invalid("frame magic, position or size"));
            }
            if journal.end + size as u64 > length {
                if capacity != 0 {
                    return Err(invalid("frame exceeds initialized extent"));
                }
                journal.repair_tail(size)?;
                break;
            }
            let write_len = layout.write_len(payload);
            journal.buffer.resize(write_len, 0);
            journal
                .file
                .read_exact_at(&mut journal.buffer, journal.end)?;
            let seal = &journal.buffer[write_len - SEAL.len()..];
            if (0..SEAL.len()).any(|n| seal[..n] == SEAL[..n] && seal[n..].iter().all(|&b| b == 0))
            {
                // Refuse to silently discard a detectable subsequent frame.
                let mut next = [0; 4];
                if journal.end + size as u64 + 4 <= length {
                    journal
                        .file
                        .read_exact_at(&mut next, journal.end + size as u64)?;
                }
                if next != [0; 4] {
                    return Err(invalid("unsealed interior frame"));
                }
                journal.repair_tail(size)?;
                break;
            }
            replay(
                epoch,
                Receipt(offset),
                checked_payload(&journal.buffer, payload)?,
            )?;
            journal.end += size as u64;
        }
        Ok((journal, epoch))
    }

    fn incomplete_header(&self, first: &[u8; HEADER], length: u64) -> io::Result<bool> {
        let offset = self.end.to_le_bytes();
        let prefix = (1..HEADER).any(|n| {
            let magic = n.min(FRAME.len());
            first[..magic] == FRAME[..magic]
                && (n <= 8 || first[8..n] == offset[..n - 8])
                && first[n..].iter().all(|&byte| byte == 0)
        });
        if !prefix {
            return Ok(false);
        }
        if self.capacity == 0 {
            return Ok(length - self.end < HEADER as u64);
        }
        let mut remaining = [0; BLOCK - HEADER];
        self.file
            .read_exact_at(&mut remaining, self.end + HEADER as u64)?;
        Ok(remaining.iter().all(|&byte| byte == 0))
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
        let write_len = self.layout.write_len(data.len());
        let frame = if let Some(direct) = &mut self.direct {
            direct.buffer(write_len)
        } else {
            self.buffer.resize(write_len, 0);
            &mut self.buffer
        };
        encode_frame(frame, data, self.end);

        let mut submitted = None;
        if matches!(
            fault,
            IoFault::ShortThenResume | IoFault::ShortKnownUnwritten | IoFault::ShortUnknown
        ) {
            let prefix = if self.direct.is_some() && size > BLOCK {
                BLOCK
            } else {
                137.min(write_len - SEAL.len())
            };
            let result = match &self.direct {
                Some(direct) if prefix == BLOCK => direct.write_prefix(prefix, self.end),
                Some(direct) => self.file.write_all_at(direct.frame(prefix), self.end),
                None => self.file.write_all_at(&self.buffer[..prefix], self.end),
            };
            if result.is_err() {
                return self.unknown();
            }
            match fault {
                IoFault::ShortThenResume => submitted = Some(prefix),
                IoFault::ShortKnownUnwritten if self.repair_tail(size).is_ok() => {
                    return Err(WriteError::Unwritten);
                }
                _ => return self.unknown(),
            }
        }

        let result = match &self.direct {
            Some(direct) => direct.write(write_len, self.end, submitted),
            None => {
                let prefix = submitted.unwrap_or_default();
                self.file
                    .write_all_at(&self.buffer[prefix..], self.end + prefix as u64)
            }
        };
        if result.is_err() || fault == IoFault::FullUnknown {
            return self.unknown();
        }
        let receipt = Receipt(self.end);
        self.end += size as u64;
        Ok(receipt)
    }

    fn unknown(&mut self) -> Result<Receipt, WriteError> {
        // Failures after submission fence this owner until replay.
        self.stopped = true;
        Err(WriteError::Unknown)
    }

    pub fn read(&self, receipt: Receipt) -> io::Result<Vec<u8>> {
        if receipt.0 >= self.end {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                "receipt not acknowledged",
            ));
        }
        let mut header = [0; HEADER];
        self.file.read_exact_at(&mut header, receipt.0)?;
        let len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
        let offset = u64::from_le_bytes(header[8..16].try_into().unwrap());
        let size = frame_size(len);
        if header[..4] != FRAME
            || offset != receipt.0
            || size > MAX_FRAME
            || offset + size as u64 > self.end
        {
            return Err(invalid("receipt header"));
        }
        let mut frame = vec![0; self.layout.write_len(len)];
        self.file.read_exact_at(&mut frame, offset)?;
        Ok(checked_payload(&frame, len)?.to_vec())
    }

    pub fn stopped(&self) -> bool {
        self.stopped
    }

    pub fn end(&self) -> u64 {
        self.end
    }
}

fn encode_frame(frame: &mut [u8], data: &[u8], offset: u64) {
    let payload_end = HEADER + data.len();
    let footer = frame.len() - FOOTER;
    frame[..4].copy_from_slice(&FRAME);
    frame[4..8].copy_from_slice(&(data.len() as u32).to_le_bytes());
    frame[8..HEADER].copy_from_slice(&offset.to_le_bytes());
    frame[HEADER..payload_end].copy_from_slice(data);
    let checksum = crc32fast::hash(&frame[..payload_end]);
    frame[payload_end..footer].fill(0);
    frame[footer..footer + 4].copy_from_slice(&checksum.to_le_bytes());
    frame[footer + 4..].copy_from_slice(&SEAL);
}

fn frame_size(payload: usize) -> usize {
    (HEADER + payload + FOOTER).next_multiple_of(BLOCK)
}

fn checked_payload(frame: &[u8], len: usize) -> io::Result<&[u8]> {
    let footer = frame.len() - FOOTER;
    let checksum = u32::from_le_bytes(frame[footer..footer + 4].try_into().unwrap());
    if frame[footer + 4..] != SEAL || checksum != crc32fast::hash(&frame[..HEADER + len]) {
        return Err(invalid("sealed frame checksum or seal"));
    }
    Ok(&frame[HEADER..HEADER + len])
}
