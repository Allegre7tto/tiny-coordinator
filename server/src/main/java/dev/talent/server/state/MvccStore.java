package dev.talent.server.state;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * MVCC storage. Callers serialize mutations through CoordinatorStateMachine (single writer,
 * the Raft mailbox thread). Reads may run concurrently with the writer without any external
 * locking: {@link ConcurrentSkipListMap} and {@link CopyOnWriteArrayList} guarantee that a
 * reader never observes a torn structure, and every read that walks a per-key version chain
 * takes a point-in-time snapshot via {@code toArray()} before scanning it, so a concurrent
 * {@link #compact} can never invalidate memory a reader is still looking at.
 */
public final class MvccStore {
    public record Put(KvRecord current, KvRecord previous) {}
    public record Delete(KvRecord tombstone, KvRecord previous) {}
    public record Range(List<KvRecord> values, long count, boolean more) {
        public Range {
            values = List.copyOf(values);
        }
    }

    private final ConcurrentSkipListMap<ByteKey, CopyOnWriteArrayList<KvRecord>> histories =
            new ConcurrentSkipListMap<>();
    private volatile long revision;
    private volatile long compactedRevision;

    public long revision() {
        return revision;
    }

    public long compactedRevision() {
        return compactedRevision;
    }

    /**
     * Reserves the next revision number for an upcoming mutation without publishing it.
     * The returned value is used to tag every {@link KvRecord} the caller is about to write
     * (possibly across several {@link #put}/{@link #delete} calls, as in a multi-key
     * transaction), but {@link #revision()} keeps returning the previous value until
     * {@link #commitRevision} is called. This means concurrent readers using the default
     * "latest" revision in {@link #range} never observe a revision whose writes are only
     * partially applied.
     */
    public long peekWriteRevision() {
        return revision + 1;
    }

    /**
     * Publishes {@code writeRevision} as the new current revision. This is the single point
     * where a mutation becomes visible to readers using {@link #range} with the default
     * "latest" revision. Must be called exactly once per {@link #peekWriteRevision} call,
     * after all of that mutation's writes have been applied.
     */
    public void commitRevision(long writeRevision) {
        if (writeRevision != revision + 1) {
            throw new IllegalArgumentException(
                    "commit revision " + writeRevision + " is not the pending revision "
                            + (revision + 1));
        }
        revision = writeRevision;
    }

    public Put put(ByteKey key, byte[] value, long leaseId, long atRevision) {
        requireCurrentMutation(atRevision);
        CopyOnWriteArrayList<KvRecord> history =
                histories.computeIfAbsent(key, ignored -> new CopyOnWriteArrayList<>());
        KvRecord previous = latestLive(history);
        long createRevision = previous == null ? atRevision : previous.createRevision();
        long version = previous == null ? 1 : previous.version() + 1;
        KvRecord current = new KvRecord(
                key, value, createRevision, atRevision, version, leaseId, false);
        history.add(current);
        return new Put(current, previous);
    }

    public Delete delete(ByteKey key, long atRevision) {
        requireCurrentMutation(atRevision);
        CopyOnWriteArrayList<KvRecord> history = histories.get(key);
        KvRecord previous = history == null ? null : latestLive(history);
        if (previous == null) {
            return null;
        }
        KvRecord tombstone = new KvRecord(
                key,
                new byte[0],
                previous.createRevision(),
                atRevision,
                previous.version() + 1,
                0,
                true);
        history.add(tombstone);
        return new Delete(tombstone, previous);
    }

    public KvRecord current(ByteKey key) {
        CopyOnWriteArrayList<KvRecord> history = histories.get(key);
        return history == null ? null : latestLive(history);
    }

    public Range range(
            ByteKey start, ByteKey endExclusive, long atRevision, long limit, boolean keysOnly) {
        return range(start, endExclusive, atRevision, limit, keysOnly, revision);
    }

    /**
     * Same as {@link #range(ByteKey, ByteKey, long, long, boolean)}, but resolves "latest"
     * ({@code atRevision == 0}) and validates the not-yet-written bound against
     * {@code visibleThrough} instead of the store's published {@link #revision}. This lets a
     * transaction observe its own writes as of {@code visibleThrough == writeRevision} before
     * those writes are published to every other reader via {@link #commitRevision}.
     */
    public Range range(
            ByteKey start,
            ByteKey endExclusive,
            long atRevision,
            long limit,
            boolean keysOnly,
            long visibleThrough) {
        long target = atRevision == 0 ? visibleThrough : atRevision;
        if (atRevision != 0 && target <= compactedRevision) {
            throw new CompactedException(compactedRevision);
        }
        if (target > visibleThrough) {
            throw new IllegalArgumentException("requested revision is in the future");
        }
        NavigableMap<ByteKey, CopyOnWriteArrayList<KvRecord>> selected = endExclusive == null
                ? histories.subMap(start, true, start, true)
                : histories.subMap(start, true, endExclusive, false);
        List<KvRecord> all = new ArrayList<>();
        for (CopyOnWriteArrayList<KvRecord> history : selected.values()) {
            KvRecord value = at(history, target);
            if (value != null && !value.tombstone()) {
                all.add(keysOnly ? value.withoutValue() : value);
            }
        }
        long count = all.size();
        boolean more = limit > 0 && count > limit;
        if (more) {
            all = new ArrayList<>(all.subList(0, Math.toIntExact(limit)));
        }
        return new Range(all, count, more);
    }

    public List<ByteKey> liveKeys(ByteKey start, ByteKey endExclusive) {
        NavigableMap<ByteKey, CopyOnWriteArrayList<KvRecord>> selected = endExclusive == null
                ? histories.subMap(start, true, start, true)
                : histories.subMap(start, true, endExclusive, false);
        return selected.entrySet().stream()
                .filter(entry -> latestLive(entry.getValue()) != null)
                .map(java.util.Map.Entry::getKey)
                .toList();
    }

    /**
     * Removes obsolete versions while retaining the last version at or before
     * the compact point as the anchor for all later reads. Only ever invoked by the
     * single Raft apply thread; concurrent readers are protected because {@link #at} and
     * {@link #latestLive} always take a point-in-time snapshot of the affected version chain
     * before scanning it, so this never invalidates memory a concurrent read still depends on.
     */
    public int compact(long throughRevision) {
        if (throughRevision <= compactedRevision || throughRevision > revision) {
            throw new IllegalArgumentException("invalid compaction revision " + throughRevision);
        }
        int removed = 0;
        var iterator = histories.entrySet().iterator();
        while (iterator.hasNext()) {
            CopyOnWriteArrayList<KvRecord> history = iterator.next().getValue();
            int anchor = -1;
            for (int i = 0; i < history.size(); i++) {
                if (history.get(i).modificationRevision() <= throughRevision) {
                    anchor = i;
                } else {
                    break;
                }
            }
            if (anchor > 0) {
                removed += anchor;
                history.subList(0, anchor).clear();
            }
            if (history.size() == 1
                    && history.getFirst().tombstone()
                    && history.getFirst().modificationRevision() <= throughRevision) {
                iterator.remove();
                removed++;
            }
        }
        compactedRevision = throughRevision;
        return removed;
    }

    public NavigableMap<ByteKey, List<KvRecord>> copyHistories() {
        NavigableMap<ByteKey, List<KvRecord>> copy = new TreeMap<>();
        histories.forEach((key, history) -> copy.put(key, List.copyOf(history)));
        return Collections.unmodifiableNavigableMap(copy);
    }

    /**
     * Builds a fresh, independent store from restored snapshot data. Never mutates an
     * existing instance in place: the caller is expected to atomically swap its reference
     * to the previous store for the one returned here, so concurrent readers either see the
     * fully-old or fully-new generation, never a partially-restored blend.
     */
    public static MvccStore restore(
            long restoredRevision,
            long restoredCompactedRevision,
            NavigableMap<ByteKey, List<KvRecord>> restoredHistories) {
        if (restoredRevision < 0
                || restoredCompactedRevision < 0
                || restoredCompactedRevision > restoredRevision) {
            throw new IllegalArgumentException("invalid restored MVCC revisions");
        }
        MvccStore fresh = new MvccStore();
        restoredHistories.forEach((key, history) -> {
            if (history.isEmpty()) {
                throw new IllegalArgumentException("empty MVCC history");
            }
            fresh.histories.put(key, new CopyOnWriteArrayList<>(history));
        });
        fresh.revision = restoredRevision;
        fresh.compactedRevision = restoredCompactedRevision;
        return fresh;
    }

    private void requireCurrentMutation(long atRevision) {
        if (atRevision != revision + 1) {
            throw new IllegalArgumentException(
                    "mutation revision " + atRevision + " is not the pending revision "
                            + (revision + 1));
        }
    }

    private static KvRecord latestLive(CopyOnWriteArrayList<KvRecord> history) {
        KvRecord[] snapshot = history.toArray(new KvRecord[0]);
        if (snapshot.length == 0) {
            return null;
        }
        KvRecord latest = snapshot[snapshot.length - 1];
        return latest.tombstone() ? null : latest;
    }

    private static KvRecord at(CopyOnWriteArrayList<KvRecord> history, long revision) {
        KvRecord[] snapshot = history.toArray(new KvRecord[0]);
        for (int i = snapshot.length - 1; i >= 0; i--) {
            if (snapshot[i].modificationRevision() <= revision) {
                return snapshot[i];
            }
        }
        return null;
    }
}
