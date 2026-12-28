use anyhow::{Context, Result, ensure};
use raft::{Config, Entry, Id, Index, Pos, Snapshot, State, Term};
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"TCW1";

#[derive(Serialize, Deserialize)]
struct Base {
    initial: Config,
    snap: Option<Snapshot>,
}

#[derive(Serialize, Deserialize)]
struct Tail<E> {
    term: Term,
    vote: Option<Id>,
    commit: Index,
    keep: usize,
    entries: E,
}

pub struct Wal {
    dir: PathBuf,
    file: File,
    base: Option<Pos>,
    log: Vec<Pos>,
}

impl Wal {
    pub fn open(dir: impl AsRef<Path>, initial: Config) -> Result<(Self, State)> {
        let dir = dir.as_ref().to_owned();
        fs::create_dir_all(&dir)?;
        let path = dir.join("raft.wal");
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("open {}", path.display()))?;
        let mut state = State::new(initial);
        let mut base = None;
        if file.metadata()?.len() != 0 {
            let mut magic = [0; 4];
            file.read_exact(&mut magic)?;
            ensure!(&magic == MAGIC, "unknown WAL format");
            let bytes = frame(&mut file)?.context("missing WAL checkpoint")?;
            let head: Base = bincode::deserialize(&bytes)?;
            state.initial = head.initial;
            state.snapshot = head.snap;
            base = Some(state.base());
            loop {
                let offset = file.stream_position()?;
                let Some(bytes) = frame(&mut file)? else {
                    file.set_len(offset)?;
                    file.seek(io::SeekFrom::Start(offset))?;
                    break;
                };
                let tail: Tail<Vec<Entry>> = bincode::deserialize(&bytes)?;
                ensure!(
                    tail.keep <= state.log.len(),
                    "WAL suffix starts beyond the log"
                );
                state.log.truncate(tail.keep);
                state.log.extend(tail.entries);
                state.term = tail.term;
                state.vote = tail.vote;
                state.commit = tail.commit;
            }
            let first = state.base().index;
            ensure!(
                (first..=first + state.log.len() as u64).contains(&state.commit),
                "invalid WAL commit index"
            );
            ensure!(
                state
                    .log
                    .iter()
                    .zip(first + 1..)
                    .all(|(entry, idx)| entry.pos.index == idx),
                "non-contiguous WAL"
            );
        }
        let log = state.log.iter().map(|entry| entry.pos).collect();
        let mut wal = Self {
            dir,
            file,
            base,
            log,
        };
        if base.is_none() {
            wal.save(&state)?;
        }
        Ok((wal, state))
    }

    pub fn save(&mut self, state: &State) -> Result<()> {
        let base = state.base();
        if self.base != Some(base) {
            // Replace checkpoint and retained suffix together. Recovery never sees half a snapshot.
            let path = self.dir.join("raft.tmp");
            let mut fresh = File::create(&path)?;
            fresh.write_all(MAGIC)?;
            write_frame(
                &mut fresh,
                &Base {
                    initial: state.initial.clone(),
                    snap: state.snapshot.clone(),
                },
            )?;
            write_tail(&mut fresh, state, 0)?;
            fresh.sync_all()?;
            fs::rename(path, self.dir.join("raft.wal"))?;
            File::open(&self.dir)?.sync_all()?;
            self.file = fresh;
            self.base = Some(base);
        } else {
            let keep = self
                .log
                .iter()
                .zip(&state.log)
                .take_while(|(pos, entry)| **pos == entry.pos)
                .count();
            write_tail(&mut self.file, state, keep)?;
            self.file.sync_data()?;
        }
        self.log.clear();
        self.log.extend(state.log.iter().map(|entry| entry.pos));
        Ok(())
    }
}

fn write_tail(file: &mut File, state: &State, keep: usize) -> Result<()> {
    write_frame(
        file,
        &Tail {
            term: state.term,
            vote: state.vote,
            commit: state.commit,
            keep,
            entries: &state.log[keep..],
        },
    )
}

fn write_frame(file: &mut File, value: &impl Serialize) -> Result<()> {
    let bytes = bincode::serialize(value)?;
    file.write_all(&u32::try_from(bytes.len())?.to_le_bytes())?;
    file.write_all(&bytes)?;
    Ok(())
}

fn frame(file: &mut File) -> Result<Option<Vec<u8>>> {
    let mut size = [0; 4];
    if let Err(err) = file.read_exact(&mut size) {
        return if err.kind() == io::ErrorKind::UnexpectedEof {
            Ok(None)
        } else {
            Err(err.into())
        };
    }
    let size = u64::from(u32::from_le_bytes(size));
    if size > file.metadata()?.len() - file.stream_position()? {
        return Ok(None);
    }
    let mut bytes = vec![0; size as usize];
    file.read_exact(&mut bytes)?;
    Ok(Some(bytes))
}
