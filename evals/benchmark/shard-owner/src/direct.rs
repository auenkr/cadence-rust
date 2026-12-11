use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::mem::MaybeUninit;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::Path;

use crate::journal::{BLOCK, MAX_FRAME};

#[repr(align(4096))]
struct Frame([u8; MAX_FRAME]);

pub struct DirectWrites {
    file: File,
    frame: Box<Frame>,
}

impl DirectWrites {
    pub fn open(path: &Path, locked: &File) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_DIRECT | libc::O_DSYNC)
            .open(path)?;
        let actual = file.metadata()?;
        let expected = locked.metadata()?;
        if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "journal file changed",
            ));
        }
        let fd = file.as_raw_fd();
        let mut stat = MaybeUninit::<libc::statx>::zeroed();
        // SAFETY: the descriptor is live and stat points to writable storage.
        let result = unsafe {
            libc::statx(
                fd,
                c"".as_ptr(),
                libc::AT_EMPTY_PATH,
                libc::STATX_DIOALIGN,
                stat.as_mut_ptr(),
            )
        };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the space was zeroed and statx completed successfully.
        let stat = unsafe { stat.assume_init() };
        let memory = stat.stx_dio_mem_align as usize;
        let offset = stat.stx_dio_offset_align as usize;
        if stat.stx_mask & libc::STATX_DIOALIGN == 0
            || memory == 0
            || offset == 0
            || !BLOCK.is_multiple_of(memory)
            || !BLOCK.is_multiple_of(offset)
        {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                format!("unsupported direct I/O alignment: memory={memory}, offset={offset}"),
            ));
        }
        // SAFETY: F_GETFL reads flags from the live descriptor.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        let required = libc::O_DIRECT | libc::O_DSYNC;
        if flags & required != required {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "direct flags missing",
            ));
        }
        Ok(Self {
            file,
            frame: Box::new(Frame([0; MAX_FRAME])),
        })
    }

    pub fn buffer(&mut self, size: usize) -> &mut [u8] {
        &mut self.frame.0[..size]
    }

    pub fn frame(&self, size: usize) -> &[u8] {
        &self.frame.0[..size]
    }

    pub fn write_prefix(&self, size: usize, offset: u64) -> io::Result<()> {
        if self.file.write_at(self.frame(size), offset)? != size {
            return Err(io::Error::from(ErrorKind::WriteZero));
        }
        Ok(())
    }

    pub fn write(&self, size: usize, offset: u64, submitted: Option<usize>) -> io::Result<()> {
        let frame = self.frame(size);
        let written = match submitted {
            Some(prefix) => prefix,
            None => self.file.write_at(frame, offset)?,
        };
        if written == size {
            return Ok(());
        }
        // A remainder write could be unaligned. The slot is private and the
        // receipt has yet to advance. Retry the identical whole frame once.
        // An error or further short result leaves the outcome uncertain.
        if written > 0 && written < size && self.file.write_at(frame, offset)? == size {
            return Ok(());
        }
        Err(io::Error::from(ErrorKind::WriteZero))
    }
}
