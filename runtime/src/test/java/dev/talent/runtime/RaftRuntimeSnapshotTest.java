package dev.talent.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.talent.raft.ClusterConfiguration;
import dev.talent.raft.RaftCore;
import dev.talent.raft.RaftEffect;
import dev.talent.raft.RaftEvent;
import dev.talent.raft.RaftSnapshot;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import org.junit.jupiter.api.Test;

/**
 * Regression coverage for the InstallSnapshot P0: restoring the state machine used to
 * re-enqueue the follow-up {@link RaftEvent.SnapshotInstalled} event at the back of the
 * mailbox, dropping the original RPC's {@code inboundReply} and letting any event queued
 * during the restore's IO run before {@link RaftCore} learned the restore had happened.
 *
 * <p>Uses a {@link ManualExecutor} instead of a fully synchronous one so the test can attach
 * a completion listener to the RPC reply <em>before</em> the mailbox is actually drained,
 * which is what lets it assert not just that the reply completes, but the exact order in
 * which it completes relative to another event that arrives mid-restore.
 */
class RaftRuntimeSnapshotTest {

    @Test
    void installSnapshotReplyIsPreservedAndNoOtherEventIsHandledMidRestore() {
        List<String> order = new ArrayList<>();
        long leaderId = 1;
        long followerId = 2;
        RaftCore follower = new RaftCore(
                followerId, ClusterConfiguration.stable(Set.of(1L, 2L, 3L)), 1_000, 100);
        RaftSnapshot snapshot = new RaftSnapshot(
                5, 1, ClusterConfiguration.stable(Set.of(1L, 2L, 3L)), new byte[] {1, 2, 3});

        RaftRuntime[] runtimeHolder = new RaftRuntime[1];
        int[] restores = {0};
        ReplicatedStateMachine machine = new ReplicatedStateMachine() {
            @Override
            public void apply(long index, long term, byte[] command) { }

            @Override
            public void restore(byte[] bytes) {
                restores[0]++;
                order.add("restore");
                // Stand-in for a concurrent producer racing an unrelated event into the
                // mailbox while this restore IO is in flight. With a real concurrent caller
                // this would land in the queue before a re-enqueued SnapshotInstalled event;
                // here it lands while drain() is still on this same call stack, reproducing
                // the same ordering deterministically.
                CompletableFuture<Long> intruder = runtimeHolder[0]
                        .propose("intruder".getBytes(StandardCharsets.UTF_8))
                        .toCompletableFuture();
                intruder.whenComplete((value, error) -> order.add("intruder"));
            }
        };

        ManualExecutor executor = new ManualExecutor();
        RaftRuntime runtime = new RaftRuntime(
                follower,
                (target, request) -> new CompletableFuture<>(),
                new NoopStorage(),
                machine,
                executor);
        runtimeHolder[0] = runtime;
        runtime.start();
        executor.runAll();

        CompletableFuture<RaftEffect.Rpc> reply = runtime
                .receive(leaderId, new RaftEvent.InstallSnapshot(leaderId, 1, leaderId, snapshot))
                .toCompletableFuture();
        reply.whenComplete((value, error) -> order.add("reply"));
        assertFalse(reply.isDone(), "reply must not complete until the mailbox is drained");

        executor.runAll();

        assertEquals(1, restores[0], "restore() must run exactly once");
        assertTrue(reply.isDone(), "the original InstallSnapshot RPC reply must complete");
        RaftEffect.SnapshotResponse response =
                assertInstanceOf(RaftEffect.SnapshotResponse.class, reply.join());
        assertTrue(response.installed());
        assertEquals(5, response.lastIncludedIndex());
        assertEquals(5, runtime.status().appliedIndex());

        assertEquals(
                List.of("restore", "reply", "intruder"),
                order,
                "RaftCore must process SnapshotInstalled and complete the pending RPC reply"
                        + " before any other queued mailbox event is handled");
    }

    @Test
    void failedRestoreCompletesOriginalReplyWithoutAdvancingCore() {
        long leaderId = 1;
        RaftCore follower = new RaftCore(
                2, ClusterConfiguration.stable(Set.of(1L, 2L, 3L)), 1_000, 100);
        RaftSnapshot snapshot = new RaftSnapshot(
                5, 1, ClusterConfiguration.stable(Set.of(1L, 2L, 3L)), new byte[] {1, 2, 3});
        ReplicatedStateMachine machine = new ReplicatedStateMachine() {
            @Override
            public void apply(long index, long term, byte[] command) { }

            @Override
            public void restore(byte[] bytes) {
                throw new IllegalArgumentException("invalid snapshot");
            }
        };

        ManualExecutor executor = new ManualExecutor();
        RaftRuntime runtime = new RaftRuntime(
                follower,
                (target, request) -> new CompletableFuture<>(),
                new NoopStorage(),
                machine,
                executor);
        runtime.start();
        executor.runAll();

        CompletableFuture<RaftEffect.Rpc> reply = runtime
                .receive(leaderId, new RaftEvent.InstallSnapshot(leaderId, 1, leaderId, snapshot))
                .toCompletableFuture();
        executor.runAll();

        RaftEffect.SnapshotResponse response =
                assertInstanceOf(RaftEffect.SnapshotResponse.class, reply.join());
        assertFalse(response.installed());
        assertEquals(0, response.lastIncludedIndex());
        assertEquals(0, runtime.status().appliedIndex());
        assertTrue(runtime.healthy());
    }

    @Test
    void persistenceFailureAfterRestoreCompletesOriginalReplyExceptionally() {
        long leaderId = 1;
        RaftCore follower = new RaftCore(
                2, ClusterConfiguration.stable(Set.of(1L, 2L, 3L)), 1_000, 100);
        RaftSnapshot snapshot = new RaftSnapshot(
                5, 1, ClusterConfiguration.stable(Set.of(1L, 2L, 3L)), new byte[] {1, 2, 3});
        RaftStorage storage = new NoopStorage() {
            @Override
            public void persist(RaftEffect.PersistentState state) throws IOException {
                throw new IOException("disk full");
            }
        };
        ReplicatedStateMachine machine = new ReplicatedStateMachine() {
            @Override
            public void apply(long index, long term, byte[] command) { }

            @Override
            public void restore(byte[] bytes) { }
        };

        ManualExecutor executor = new ManualExecutor();
        RaftRuntime runtime = new RaftRuntime(
                follower,
                (target, request) -> new CompletableFuture<>(),
                storage,
                machine,
                executor);
        runtime.start();
        executor.runAll();

        CompletableFuture<RaftEffect.Rpc> reply = runtime
                .receive(leaderId, new RaftEvent.InstallSnapshot(leaderId, 1, leaderId, snapshot))
                .toCompletableFuture();
        executor.runAll();

        assertTrue(reply.isCompletedExceptionally());
        CompletionException problem = assertThrows(CompletionException.class, reply::join);
        assertInstanceOf(UncheckedIOException.class, problem.getCause());
        assertFalse(runtime.healthy());
    }

    /** Runs submitted tasks only when explicitly told to, instead of inline like Runnable::run. */
    private static final class ManualExecutor implements Executor {
        private final Deque<Runnable> tasks = new ArrayDeque<>();

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        void runAll() {
            Runnable task;
            while ((task = tasks.poll()) != null) {
                task.run();
            }
        }
    }

    private static class NoopStorage implements RaftStorage {
        @Override
        public Optional<Recovered> recover() {
            return Optional.empty();
        }

        @Override
        public void persist(RaftEffect.PersistentState state) throws IOException { }

        @Override
        public void persistSnapshot(RaftSnapshot snapshot) { }
    }
}
