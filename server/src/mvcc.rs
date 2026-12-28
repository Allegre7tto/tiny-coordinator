use crate::state::{Fault, invalid};
use im::OrdMap;
use proto::coordinator::{Event, EventType, KeyValue, RangeRequest, RangeResponse, ResponseHeader};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

#[derive(Clone, Serialize, Deserialize)]
struct Version {
    value: Arc<[u8]>,
    create: i64,
    rev: i64,
    version: i64,
    lease: i64,
    tomb: bool,
}

impl Version {
    fn proto(&self, key: &[u8], keys: bool) -> KeyValue {
        KeyValue {
            key: key.to_vec(),
            value: if keys {
                Vec::new()
            } else {
                self.value.to_vec()
            },
            createrev: self.create,
            modrev: self.rev,
            version: self.version,
            lease: self.lease,
        }
    }

    fn event(&self, key: &[u8], prev: Option<&Version>) -> Event {
        Event {
            r#type: if self.tomb {
                EventType::Delete
            } else {
                EventType::Put
            } as i32,
            kv: Some(self.proto(key, false)),
            prevkv: prev.map(|v| v.proto(key, false)),
        }
    }
}

type Chain = Arc<Vec<Version>>;

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Mvcc {
    hist: OrdMap<Vec<u8>, Chain>,
    pub rev: i64,
    pub compacted: i64,
}

type KeyRange<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

pub(crate) fn bounds<'a>(key: &'a [u8], end: &'a [u8]) -> Result<KeyRange<'a>, Fault> {
    if key.is_empty() || (!end.is_empty() && end < key) {
        return Err(invalid("invalid key range"));
    }
    Ok((
        Bound::Included(key),
        if end.is_empty() {
            Bound::Included(key)
        } else {
            Bound::Excluded(end)
        },
    ))
}

impl Mvcc {
    pub fn current(&self, key: &[u8]) -> Option<KeyValue> {
        self.hist
            .get(key)?
            .last()
            .filter(|v| !v.tomb)
            .map(|v| v.proto(key, false))
    }

    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>, lease: i64, rev: i64) -> Event {
        let entry = self
            .hist
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Vec::new()));
        let chain = Arc::make_mut(entry);
        let prev = chain.last().filter(|v| !v.tomb);
        let next = Version {
            value: value.into(),
            create: prev.map_or(rev, |v| v.create),
            rev,
            version: prev.map_or(1, |v| v.version + 1),
            lease,
            tomb: false,
        };
        let event = next.event(&key, prev);
        chain.push(next);
        event
    }

    pub fn delete(&mut self, key: &[u8], rev: i64) -> Option<Event> {
        let chain = Arc::make_mut(self.hist.get_mut(key)?);
        let prev = chain.last().filter(|v| !v.tomb)?;
        let next = Version {
            value: Arc::from([]),
            create: prev.create,
            rev,
            version: prev.version + 1,
            lease: 0,
            tomb: true,
        };
        let event = next.event(key, Some(prev));
        chain.push(next);
        Some(event)
    }

    pub fn live(&self, key: &[u8], end: &[u8]) -> Result<Vec<Vec<u8>>, Fault> {
        let bounds = bounds(key, end)?;
        Ok(self
            .hist
            .range::<_, [u8]>(bounds)
            .filter(|(_, chain)| !chain.last().unwrap().tomb)
            .map(|(key, _)| key.clone())
            .collect())
    }

    pub fn range(&self, req: &RangeRequest, visible: i64) -> Result<RangeResponse, Fault> {
        let bounds = bounds(&req.key, &req.rangeend)?;
        let rev = if req.revision == 0 {
            visible
        } else {
            req.revision
        };
        if req.revision != 0 && rev <= self.compacted {
            return Err(Fault::Compacted(self.compacted));
        }
        if rev > visible {
            return Err(invalid("requested revision is in the future"));
        }
        let mut kvs = Vec::new();
        let mut count = 0;
        for (key, chain) in self.hist.range::<_, [u8]>(bounds) {
            let end = chain.partition_point(|v| v.rev <= rev);
            if end != 0 && !chain[end - 1].tomb {
                count += 1;
                if req.limit <= 0 || count <= req.limit {
                    kvs.push(chain[end - 1].proto(key, req.keysonly));
                }
            }
        }
        Ok(RangeResponse {
            header: Some(ResponseHeader {
                revision: rev,
                ..Default::default()
            }),
            more: count > kvs.len() as i64,
            count,
            kvs,
        })
    }

    pub fn compact(&mut self, rev: i64) -> Result<i64, Fault> {
        if rev <= self.compacted || rev > self.rev {
            return Err(invalid("invalid compaction revision"));
        }
        let mut removed = 0;
        let mut hist = OrdMap::new();
        for (key, chain) in &self.hist {
            let cut = chain.partition_point(|v| v.rev <= rev).saturating_sub(1);
            let retained = &chain[cut..];
            removed += cut as i64;
            if retained.len() == 1 && retained[0].tomb && retained[0].rev <= rev {
                removed += 1;
            } else {
                let chain = if cut == 0 {
                    chain.clone()
                } else {
                    Arc::new(retained.to_vec())
                };
                hist.insert(key.clone(), chain);
            }
        }
        self.hist = hist;
        self.compacted = rev;
        Ok(removed)
    }

    pub fn history(&self) -> impl Iterator<Item = (i64, Vec<Event>)> {
        let mut batches: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (key, chain) in &self.hist {
            let mut prev = None;
            for ver in chain.iter() {
                if ver.rev > self.compacted {
                    batches
                        .entry(ver.rev)
                        .or_default()
                        .push(ver.event(key, prev));
                }
                prev = (!ver.tomb).then_some(ver);
            }
        }
        batches.into_iter()
    }
}
