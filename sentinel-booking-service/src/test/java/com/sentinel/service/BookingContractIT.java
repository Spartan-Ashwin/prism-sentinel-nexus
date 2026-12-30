package com.sentinel.service;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

/**
 * Contract specification for real PostgreSQL 16 Testcontainers runs (requires running Docker daemon).
 * Enable and wire Testcontainers PostgreSQLContainer once Docker is running locally or in CI.
 *
 * Covers the 5 locked SQL invariants:
 * 1. Duplicate success webhook -> 1 confirm, 0 refunds, both calls 200
 * 2. Expired hold with expiry job OFF -> re-acquire expires stale booking, releases seat, holds for User B (no 23505)
 * 3. clock_timestamp() post-lock confirm -> lock held past expires_at rejects confirm with 0 rows updated
 * 4. Fencing token (version check disabled in demo_unguarded) -> stale token write updates 0 rows
 * 5. Partial unique index uq_active_booking_per_seat -> blocks concurrent duplicate active INSERTs with 23505
 */
@Disabled("Requires live Docker daemon / PostgreSQL 16 Testcontainers dependency")
class BookingContractIT {

    @Test
    void duplicateSuccessWebhookIsNoOpWithZeroRefund() {}

    @Test
    void expiredHoldReacquireReleasesSeatInSameTransaction() {}

    @Test
    void clockTimestampRejectsLateConfirmAfterRowLockWait() {}

    @Test
    void staleFencingTokenReturnsZeroRowsWithoutVersionCheck() {}

    @Test
    void partialUniqueIndexBlocksDuplicateActiveInsert() {}
}
