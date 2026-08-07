package dev.talent.server.state;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import dev.talent.proto.coordinator.Command;
import dev.talent.proto.coordinator.CompactRequest;
import dev.talent.proto.coordinator.PutRequest;
import dev.talent.proto.coordinator.RangeRequest;
import dev.talent.proto.coordinator.RequestOp;
import dev.talent.proto.coordinator.TxnRequest;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Verifies that the lock-free read path (ConcurrentSkipListMap/CopyOnWriteArrayList-backed
 * MvccStore, ConcurrentHashMap-backed LeaseRegistry, and the narrow snapshotBoundary lock
 * shared only by apply/advance/restore/snapshot) never exposes readers to a torn or corrupted
 * view, even while the single writer thread is concurrently mutating, compacting, restoring,
 * or snapshotting state.
 */
class CoordinatorStateMachineConcurrencyTest {
    private static final ByteString KEY = ByteString.copyFromUtf8("key");

    @Test
    void concurrentPutsAndRangeReadsNeverCorruptData() throws InterruptedException {
        CoordinatorStateMachine state = state();
        int writes = 5_000;
        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean done = new AtomicBoolean(false);

        Thread writer = new Thread(() -> {
            for (int i = 1; i <= writes; i++) {
                apply(state, i, Command.newBuilder().setPut(put(KEY, "v" + i)).build());
            }
            done.set(true);
        });

        ExecutorService readers = Executors.newFixedThreadPool(4);
        for (int r = 0; r < 4; r++) {
            readers.submit(() -> {
                while (!done.get()) {
                    try {
                        MvccStore.Range range = state.range(range(KEY));
                        if (range.count() > 0) {
                            KvRecord record = range.values().getFirst();
                            String expected = "v" + record.modificationRevision();
                            if (!expected.equals(new String(record.value()))) {
                                failed.set(true);
                                failure.set(new AssertionError(
                                        "expected " + expected + " but got "
                                                + new String(record.value())));
                            }
                        }
                    } catch (Throwable problem) {
                        failed.set(true);
                        failure.set(problem);
                    }
                }
            });
        }

        writer.start();
        writer.join(30_000);
        readers.shutdown();
        assertTrue(readers.awaitTermination(10, TimeUnit.SECONDS));

        if (failed.get()) {
            fail("concurrent range read observed inconsistent data", failure.get());
        }
        assertEquals(writes, state.appliedIndex());
    }

    @Test
    void compactionNeverCorruptsConcurrentRangeReads() throws InterruptedException {
        CoordinatorStateMachine state = state();
        int writes = 4_000;
        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean done = new AtomicBoolean(false);
        AtomicInteger raftIndex = new AtomicInteger(0);

        Thread writer = new Thread(() -> {
            for (int i = 1; i <= writes; i++) {
                apply(state, raftIndex.incrementAndGet(),
                        Command.newBuilder().setPut(put(KEY, "v" + i)).build());
                if (i % 50 == 0) {
                    long throughRevision = Math.max(1, i - 20);
                    apply(state, raftIndex.incrementAndGet(), Command.newBuilder()
                            .setCompact(CompactRequest.newBuilder().setRevision(throughRevision))
                            .build());
                }
            }
            done.set(true);
        });

        ExecutorService readers = Executors.newFixedThreadPool(4);
        for (int r = 0; r < 4; r++) {
            readers.submit(() -> {
                while (!done.get()) {
                    long requestedRevision = ThreadLocalRandom.current().nextLong(1, writes + 1);
                    try {
                        MvccStore.Range range = state.range(rangeAt(KEY, requestedRevision));
                        if (range.count() > 0) {
                            KvRecord record = range.values().getFirst();
                            String expected = "v" + record.modificationRevision();
                            boolean consistent = expected.equals(new String(record.value()))
                                    && record.modificationRevision() <= requestedRevision;
                            if (!consistent) {
                                failed.set(true);
                                failure.set(new AssertionError("torn read: " + record));
                            }
                        }
                    } catch (CompactedException expectedWhenAlreadyCompacted) {
                        // acceptable: requested revision has since been compacted away
                    } catch (IllegalArgumentException expectedWhenNotYetWritten) {
                        // acceptable: requested revision is ahead of what has been written so far
                    } catch (Throwable problem) {
                        failed.set(true);
                        failure.set(problem);
                    }
                }
            });
        }

        writer.start();
        writer.join(30_000);
        readers.shutdown();
        assertTrue(readers.awaitTermination(10, TimeUnit.SECONDS));

        if (failed.get()) {
            fail("concurrent range read raced unsafely with compaction", failure.get());
        }
    }

    @Test
    void concurrentRangeNeverObservesAHalfCommittedTransaction() throws InterruptedException {
        CoordinatorStateMachine state = state();
        ByteString keyA = bytes("a");
        ByteString keyB = bytes("b");
        ByteString keyEnd = bytes("c");
        apply(state, 1, Command.newBuilder().setPut(put(keyA, "old")).build());
        apply(state, 2, Command.newBuilder().setPut(put(keyB, "old")).build());

        int rounds = 20_000;
        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean done = new AtomicBoolean(false);

        Thread writer = new Thread(() -> {
            long index = 2;
            for (int i = 0; i < rounds; i++) {
                String value = "v" + i;
                TxnRequest txn = TxnRequest.newBuilder()
                        .addSuccess(RequestOp.newBuilder().setPut(put(keyA, value)))
                        .addSuccess(RequestOp.newBuilder().setPut(put(keyB, value)))
                        .build();
                apply(state, ++index, Command.newBuilder().setTxn(txn).build());
            }
            done.set(true);
        });

        ExecutorService readers = Executors.newFixedThreadPool(4);
        for (int r = 0; r < 4; r++) {
            readers.submit(() -> {
                while (!done.get()) {
                    try {
                        // A single Range spanning both keys resolves "latest" exactly once (one
                        // volatile read of the store's revision) and then scans both keys against
                        // that same target. If a multi-key transaction published its revision
                        // before finishing every write, this can observe one key already updated
                        // while the other is still stale -- a half-committed transaction.
                        MvccStore.Range range = state.range(spanning(keyA, keyEnd));
                        if (range.count() != 2) {
                            failed.set(true);
                            failure.set(new AssertionError(
                                    "expected both keys to be live, got " + range.count()));
                            continue;
                        }
                        String valueA = new String(range.values().get(0).value());
                        String valueB = new String(range.values().get(1).value());
                        if (!valueA.equals(valueB)) {
                            failed.set(true);
                            failure.set(new AssertionError(
                                    "observed half-committed transaction: a=" + valueA
                                            + " b=" + valueB));
                        }
                    } catch (Throwable problem) {
                        failed.set(true);
                        failure.set(problem);
                    }
                }
            });
        }

        writer.start();
        writer.join(30_000);
        readers.shutdown();
        assertTrue(readers.awaitTermination(10, TimeUnit.SECONDS));

        if (failed.get()) {
            fail("concurrent range read observed a half-committed transaction", failure.get());
        }
    }

    @Test
    void restoreNeverExposesAPartiallySwappedState() throws InterruptedException {
        CoordinatorStateMachine seedA = state();
        apply(seedA, 1, Command.newBuilder().setPut(put(KEY, "A")).build());
        byte[] snapshotA = seedA.snapshot().bytes();

        CoordinatorStateMachine seedB = state();
        apply(seedB, 1, Command.newBuilder().setPut(put(KEY, "B")).build());
        byte[] snapshotB = seedB.snapshot().bytes();

        CoordinatorStateMachine target = state();
        target.restore(snapshotA); // seed once before racing threads start: the empty initial
        // state (before any restore) would legitimately have zero records, which is not the
        // "torn restore" this test is trying to catch.
        int iterations = 2_000;
        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean done = new AtomicBoolean(false);

        Thread writer = new Thread(() -> {
            for (int i = 0; i < iterations; i++) {
                target.restore(i % 2 == 0 ? snapshotB : snapshotA);
            }
            done.set(true);
        });

        ExecutorService readers = Executors.newFixedThreadPool(4);
        for (int r = 0; r < 4; r++) {
            readers.submit(() -> {
                while (!done.get()) {
                    try {
                        MvccStore.Range range = target.range(range(KEY));
                        if (range.count() != 1) {
                            failed.set(true);
                            failure.set(new AssertionError(
                                    "expected exactly one record, got " + range.count()));
                            continue;
                        }
                        String value = new String(range.values().getFirst().value());
                        if (!value.equals("A") && !value.equals("B")) {
                            failed.set(true);
                            failure.set(new AssertionError("torn restore, got " + value));
                        }
                    } catch (Throwable problem) {
                        failed.set(true);
                        failure.set(problem);
                    }
                }
            });
        }

        writer.start();
        writer.join(30_000);
        readers.shutdown();
        assertTrue(readers.awaitTermination(10, TimeUnit.SECONDS));

        if (failed.get()) {
            fail("concurrent range observed a torn restore", failure.get());
        }
    }

    @Test
    void snapshotStaysJointlyConsistentWithConcurrentApply() throws InterruptedException {
        CoordinatorStateMachine state = state();
        int writes = 3_000;
        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean done = new AtomicBoolean(false);

        Thread writer = new Thread(() -> {
            for (int i = 1; i <= writes; i++) {
                apply(state, i, Command.newBuilder().setPut(put(KEY, "v" + i)).build());
            }
            done.set(true);
        });

        ExecutorService snapshotters = Executors.newFixedThreadPool(2);
        for (int s = 0; s < 2; s++) {
            snapshotters.submit(() -> {
                while (!done.get()) {
                    CoordinatorStateMachine.Snapshot snapshot = state.snapshot();
                    CoordinatorStateMachine restored = state();
                    try {
                        restored.restore(snapshot.bytes());
                    } catch (Throwable problem) {
                        failed.set(true);
                        failure.set(problem);
                        continue;
                    }
                    long appliedIndex = restored.appliedIndex();
                    if (appliedIndex == 0) {
                        continue;
                    }
                    if (snapshot.index() != appliedIndex || snapshot.term() != restored.appliedTerm()) {
                        failed.set(true);
                        failure.set(new AssertionError(
                                "Snapshot record position (" + snapshot.index() + ", "
                                        + snapshot.term() + ") does not match what was actually"
                                        + " restored (" + appliedIndex + ", " + restored.appliedTerm()
                                        + ")"));
                        continue;
                    }
                    if (restored.revision() != appliedIndex) {
                        failed.set(true);
                        failure.set(new AssertionError(
                                "revision " + restored.revision()
                                        + " does not match appliedIndex " + appliedIndex));
                        continue;
                    }
                    MvccStore.Range range = restored.range(range(KEY));
                    if (range.count() != 1) {
                        failed.set(true);
                        failure.set(new AssertionError("expected one record after restore"));
                        continue;
                    }
                    KvRecord record = range.values().getFirst();
                    String expected = "v" + appliedIndex;
                    if (!expected.equals(new String(record.value()))
                            || record.modificationRevision() != appliedIndex) {
                        failed.set(true);
                        failure.set(new AssertionError(
                                "torn snapshot: appliedIndex=" + appliedIndex
                                        + " but value=" + new String(record.value())
                                        + " modRev=" + record.modificationRevision()));
                    }
                }
            });
        }

        writer.start();
        writer.join(30_000);
        snapshotters.shutdown();
        assertTrue(snapshotters.awaitTermination(10, TimeUnit.SECONDS));

        if (failed.get()) {
            fail("snapshot()/restore() observed a cross-structure inconsistency", failure.get());
        }
    }

    private static CoordinatorStateMachine state() {
        return new CoordinatorStateMachine(new WatchHub(Runnable::run, 16));
    }

    private static void apply(CoordinatorStateMachine state, long index, Command command) {
        state.apply(index, 1, command.toByteArray());
    }

    private static PutRequest put(ByteString key, String value) {
        return PutRequest.newBuilder().setKey(key).setValue(bytes(value)).build();
    }

    private static RangeRequest range(ByteString key) {
        return RangeRequest.newBuilder().setKey(key).build();
    }

    private static RangeRequest rangeAt(ByteString key, long revision) {
        return RangeRequest.newBuilder().setKey(key).setRevision(revision).build();
    }

    private static ByteString bytes(String value) {
        return ByteString.copyFromUtf8(value);
    }

    private static RangeRequest spanning(ByteString start, ByteString endExclusive) {
        return RangeRequest.newBuilder().setKey(start).setRangeend(endExclusive).build();
    }
}
