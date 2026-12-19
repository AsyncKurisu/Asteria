package dev.asteria.storage;

import java.util.List;

/** Atomic database operations for Bucket ownership. */
public interface BucketOwnershipRepository {
    /** Current online sessions explicitly ready for failover with a database-fresh heartbeat. */
    List<BrokerData> healthyFailoverMembers();

    /** Selects expired ACTIVE, DRAINING and RECOVERING snapshots after the exclusive ID cursor. */
    ExpiredBucketBatch expiredBuckets(int afterBucketId, int limit);

    /** Atomically claims an exact foreign expired grant, aborting its draining transfer if present. */
    BucketOwnershipResult tryFailover(BucketData expected, BrokerSession candidate);

    /** Read-only confirmation of an uncertain failover commit; never grants or extends a lease. */
    BucketOwnershipResult confirmFailover(BucketData expected, BrokerSession candidate);

    List<BucketData> assignedTo(String brokerId);

    BucketOwnershipResult startupAcquire(BucketData expected, BrokerSession session);

    BucketOwnershipResult activate(BucketWriteScope scope, BrokerSession session);

    /** Reads the persistent snapshot; null instance means an unbound reservation. */
    BucketData getOwnership(int id);

    /** Binds only the original owner's unexpired reservation and advances its epoch. */
    BucketOwnershipResult bindInitialOwnership(BucketData expected, BrokerSession session);

    /** Renews a currently valid grant without changing the epoch; expired grants are rejected. */
    BucketOwnershipResult renew(int id, BrokerSession session, long expectedEpoch);

    /** Returns only confirmed ACTIVE renewals. Retry omitted grants individually. */
    default java.util.Map<Integer, BucketOwnershipResult> renewActive(
            java.util.List<BucketWriteScope> scopes, BrokerSession session) {
        return java.util.Map.of();
    }

    /** Claims only the exact expired snapshot, assigning a new session and a higher epoch. */
    BucketOwnershipResult tryClaimExpired(BucketData expected, BrokerSession session);

    /** Ends the current lease without clearing its owner or granting any replacement. */
    BucketOwnershipResult release(int id, BrokerSession session, long expectedEpoch);
}
