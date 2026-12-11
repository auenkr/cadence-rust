use std::io::{self, ErrorKind};
use std::path::Path;

pub fn invalid(reason: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, reason)
}

pub struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn take(&mut self, count: usize) -> io::Result<&'a [u8]> {
        let (value, tail) = self
            .0
            .split_at_checked(count)
            .ok_or_else(|| invalid("short row"))?;
        self.0 = tail;
        Ok(value)
    }

    pub fn array<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }

    pub fn number(&mut self) -> io::Result<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    pub fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let count = self
            .number()?
            .try_into()
            .map_err(|_| invalid("negative row length"))?;
        self.take(count)
    }

    pub fn finish(self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(invalid("trailing row bytes"))
        }
    }
}

pub fn number(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub fn bytes(out: &mut Vec<u8>, value: &[u8]) {
    number(out, value.len() as i64);
    out.extend_from_slice(value);
}

#[derive(Clone, Copy)]
pub struct Step<'a> {
    pub source_epoch: i64,
    pub expected: i64,
    pub node: i64,
    pub next: i64,
    pub domain: [u8; 16],
    pub run: [u8; 16],
    pub workflow: &'a [u8],
    pub batch: &'a [u8],
    pub row: &'a [u8],
    pub tasks: &'a [u8],
}

pub fn steps(data: &[u8]) -> io::Result<Vec<Step<'_>>> {
    let mut r = Reader(
        data.strip_prefix(b"echo-v1\0")
            .ok_or_else(|| invalid("fixture version"))?,
    );
    let mut steps = Vec::new();
    while !r.0.is_empty() {
        steps.push(Step {
            source_epoch: r.number()?,
            expected: r.number()?,
            node: r.number()?,
            next: r.number()?,
            domain: r.array()?,
            run: r.array()?,
            workflow: r.bytes()?,
            batch: r.bytes()?,
            row: r.bytes()?,
            tasks: r.bytes()?,
        });
    }
    Ok(steps)
}

pub fn load(path: &Path) -> io::Result<[Vec<u8>; 2]> {
    Ok([
        std::fs::read(path.join("local.bin"))?,
        std::fs::read(path.join("matching.bin"))?,
    ])
}

pub fn task_ids(mut r: Reader<'_>) -> io::Result<Vec<i64>> {
    let mut ids = Vec::new();
    while !r.0.is_empty() {
        ids.push(r.number()?);
        r.take(32)?; // Category, category type, task type and visibility timestamp.
        r.bytes()?; // Codec name.
        r.bytes()?; // Task row blob.
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_event_conditions_and_original_task_ids() {
        for (source, expected_nodes, first_tasks) in [
            (
                include_bytes!("../fixtures/local.bin").as_slice(),
                &[1, 3, 4, 7, 9, 10][..],
                &[35, 36, 37][..],
            ),
            (
                include_bytes!("../fixtures/matching.bin").as_slice(),
                &[1, 3, 4, 6, 7, 9, 10][..],
                &[35, 36, 37][..],
            ),
        ] {
            let decoded = steps(source).unwrap();
            assert_eq!(
                decoded.iter().map(|step| step.node).collect::<Vec<_>>(),
                expected_nodes
            );
            assert_eq!(decoded[0].expected, 0);
            assert_eq!(decoded.last().unwrap().next, 12);
            assert_eq!(task_ids(Reader(decoded[0].tasks)).unwrap(), first_tasks);
            for pair in decoded.windows(2) {
                assert_eq!(pair[0].next, pair[1].expected);
            }
            assert!(steps(&source[..source.len() - 1]).is_err());
        }
    }
}
