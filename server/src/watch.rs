use crate::mvcc::bounds;
use crate::state::Fault;
use proto::coordinator::{Event, WatchCreateRequest};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

const CAPACITY: usize = 256;
type Batch = (i64, Vec<Event>);

struct Subscriber {
    req: WatchCreateRequest,
    tx: mpsc::Sender<Batch>,
    stop: oneshot::Sender<Fault>,
}

#[derive(Default)]
pub(crate) struct Hub {
    next: i64,
    rev: i64,
    compacted: i64,
    history: VecDeque<Batch>,
    subs: BTreeMap<i64, Subscriber>,
}

pub(crate) struct Watch {
    pub id: i64,
    pub rev: i64,
    pub replay: Vec<Batch>,
    pub live: mpsc::Receiver<Batch>,
    pub stop: oneshot::Receiver<Fault>,
    hub: Arc<Mutex<Hub>>,
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.hub.lock().unwrap().subs.remove(&self.id);
    }
}

impl Hub {
    pub fn subscribe(hub: &Arc<Mutex<Self>>, req: WatchCreateRequest) -> Result<Watch, Fault> {
        bounds(&req.key, &req.rangeend)?;
        // Replay selection and subscription share a lock with publication: every batch is
        // either in replay or sent to live, and the API sends the created response first.
        let mut state = hub.lock().unwrap();
        if req.startrev > 0 && req.startrev <= state.compacted {
            return Err(Fault::Compacted(state.compacted));
        }
        let replay = state
            .history
            .iter()
            .filter_map(|batch| matching(&req, batch))
            .collect();
        let (tx, live) = mpsc::channel(CAPACITY);
        let (signal, stop) = oneshot::channel();
        state.next += 1;
        let id = state.next;
        state.subs.insert(
            id,
            Subscriber {
                req,
                tx,
                stop: signal,
            },
        );
        Ok(Watch {
            id,
            rev: state.rev,
            replay,
            live,
            stop,
            hub: hub.clone(),
        })
    }

    pub fn publish(&mut self, rev: i64, compacted: i64, mut events: Vec<Event>) {
        self.rev = rev;
        self.compacted = compacted;
        while self
            .history
            .front()
            .is_some_and(|batch| batch.0 <= compacted)
        {
            self.history.pop_front();
        }
        if events.is_empty() {
            return;
        }
        // Stable by key so snapshot replay has the same order as live delivery.
        events.sort_by(|a, b| a.kv.as_ref().unwrap().key.cmp(&b.kv.as_ref().unwrap().key));
        let batch = (rev, events);
        let dead: Vec<_> = self
            .subs
            .iter()
            .filter_map(|(&id, sub)| {
                let batch = matching(&sub.req, &batch)?;
                sub.tx.try_send(batch).err().map(|_| id)
            })
            .collect();
        for id in dead {
            let sub = self.subs.remove(&id).unwrap();
            let _ = sub.stop.send(Fault::WatchOverflow);
        }
        self.history.push_back(batch);
    }

    pub fn reset(&mut self, rev: i64, compacted: i64, history: impl Iterator<Item = Batch>) {
        for (_, sub) in std::mem::take(&mut self.subs) {
            let _ = sub.stop.send(Fault::Restored);
        }
        self.rev = rev;
        self.compacted = compacted;
        self.history = history.collect();
    }
}

fn matching(req: &WatchCreateRequest, (rev, events): &Batch) -> Option<Batch> {
    if *rev < req.startrev {
        return None;
    }
    let matches = |event: &&Event| {
        let key = &event.kv.as_ref().unwrap().key;
        if req.rangeend.is_empty() {
            key == &req.key
        } else {
            key >= &req.key && key < &req.rangeend
        }
    };
    let events: Vec<_> = events
        .iter()
        .filter(matches)
        .cloned()
        .map(|mut event| {
            if !req.prevkv {
                event.prevkv = None;
            }
            event
        })
        .collect();
    (!events.is_empty()).then_some((*rev, events))
}
