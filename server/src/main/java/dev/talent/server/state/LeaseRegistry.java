package dev.talent.server.state;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lease bookkeeping. Callers serialize mutations through CoordinatorStateMachine (single
 * writer, the Raft mailbox thread). All entries are immutable {@link Lease} records held in
 * concurrent maps, so reads never need external locking: a mutation always replaces a whole
 * record rather than mutating one in place.
 */
public final class LeaseRegistry {
    public record Lease(long id, long ttlSeconds, long deadlineEpochMillis, Set<ByteKey> keys) {
        public Lease {
            keys = Set.copyOf(keys);
        }
    }

    private final ConcurrentHashMap<Long, Lease> leases = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ByteKey, Long> keyToLease = new ConcurrentHashMap<>();

    public void grant(long id, long ttlSeconds, long deadlineEpochMillis) {
        if (id <= 0 || ttlSeconds <= 0 || deadlineEpochMillis <= 0) {
            throw new IllegalArgumentException("invalid lease");
        }
        if (leases.putIfAbsent(id, new Lease(id, ttlSeconds, deadlineEpochMillis, Set.of()))
                != null) {
            throw new IllegalArgumentException("lease already exists: " + id);
        }
    }

    public boolean exists(long id) {
        return id == 0 || leases.containsKey(id);
    }

    public boolean hasLease(long id) {
        return leases.containsKey(id);
    }

    public void keepAlive(long id, long deadlineEpochMillis) {
        leases.compute(id, (key, old) -> {
            if (old == null) {
                throw new IllegalArgumentException("unknown lease " + id);
            }
            if (deadlineEpochMillis <= old.deadlineEpochMillis()) {
                throw new IllegalArgumentException("lease deadline must move forward");
            }
            return new Lease(old.id(), old.ttlSeconds(), deadlineEpochMillis, old.keys());
        });
    }

    public void attach(ByteKey key, long leaseId) {
        detach(key);
        if (leaseId == 0) {
            return;
        }
        leases.compute(leaseId, (id, old) -> {
            if (old == null) {
                throw new IllegalArgumentException("unknown lease " + id);
            }
            Set<ByteKey> keys = new LinkedHashSet<>(old.keys());
            keys.add(key);
            return new Lease(old.id(), old.ttlSeconds(), old.deadlineEpochMillis(), keys);
        });
        keyToLease.put(key, leaseId);
    }

    public void detach(ByteKey key) {
        Long oldLease = keyToLease.remove(key);
        if (oldLease != null) {
            leases.computeIfPresent(oldLease, (id, old) -> {
                Set<ByteKey> keys = new LinkedHashSet<>(old.keys());
                keys.remove(key);
                return new Lease(old.id(), old.ttlSeconds(), old.deadlineEpochMillis(), keys);
            });
        }
    }

    public List<ByteKey> revoke(long id) {
        Lease lease = leases.remove(id);
        if (lease == null) {
            throw new IllegalArgumentException("unknown lease " + id);
        }
        lease.keys().forEach(keyToLease::remove);
        return List.copyOf(lease.keys());
    }

    public List<Long> expiredAt(long epochMillis) {
        return leases.values().stream()
                .filter(lease -> lease.deadlineEpochMillis() <= epochMillis)
                .map(Lease::id)
                .sorted()
                .toList();
    }

    public Lease get(long id) {
        Lease lease = leases.get(id);
        if (lease == null) {
            throw new IllegalArgumentException("unknown lease " + id);
        }
        return lease;
    }

    public List<Lease> snapshot() {
        return leases.values().stream()
                .sorted(java.util.Comparator.comparingLong(Lease::id))
                .toList();
    }

    /**
     * Builds a fresh, independent registry from restored snapshot data. Never mutates an
     * existing instance in place: the caller is expected to atomically swap its reference to
     * the previous registry for the one returned here.
     */
    public static LeaseRegistry restore(List<Lease> restored) {
        LeaseRegistry fresh = new LeaseRegistry();
        for (Lease lease : restored) {
            if (fresh.leases.put(lease.id(), lease) != null) {
                throw new IllegalArgumentException("duplicate lease " + lease.id());
            }
            for (ByteKey key : lease.keys()) {
                if (fresh.keyToLease.put(key, lease.id()) != null) {
                    throw new IllegalArgumentException("key attached to multiple leases");
                }
            }
        }
        return fresh;
    }
}
