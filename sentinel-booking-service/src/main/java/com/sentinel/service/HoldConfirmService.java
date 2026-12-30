package com.sentinel.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.model.Booking;
import com.sentinel.model.Booking.BookingStatus;
import com.sentinel.model.DriftIncident;
import com.sentinel.model.OutboxEvent;
import com.sentinel.model.Seat;
import com.sentinel.repository.BookingRepository;
import com.sentinel.repository.DriftIncidentRepository;
import com.sentinel.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Implements the locked ticketing concurrency contract:
 * - Strict lock order in every flow: seats row (FOR UPDATE) -> bookings row(s) (FOR UPDATE)
 * - Expired holds released inside the same short transaction as re-acquire
 * - Post-lock clock_timestamp() evaluated in a separate statement after SELECT ... FOR UPDATE
 * - Duplicate success webhook returns idempotent 200 no-op without refund
 * - Non-matching confirm conflict creates unique drift incident + idempotent auto-refund
 * - Monotonic fencing token from Postgres sequence checked in DB write WHERE last_fencing_token < :token
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HoldConfirmService {

    private static final String TOPIC_TICKETING = "sentinel.public.ticketing";

    private final JdbcTemplate jdbcTemplate;
    private final BookingRepository bookingRepository;
    private final OutboxEventRepository outboxRepository;
    private final DriftIncidentRepository driftRepository;
    private final RedissonClient redissonClient;
    private final TransactionTemplate transactionTemplate;
    private final PaymentSagaClient paymentSagaClient;
    private final ObjectMapper objectMapper;

    private final AtomicBoolean redisLockEnabled = new AtomicBoolean(true);
    private final AtomicBoolean preLockCheckEnabled = new AtomicBoolean(true);
    private final AtomicBoolean expiryJobEnabled = new AtomicBoolean(true);

    @Value("${sentinel.hold.default-ttl-seconds:120}")
    private int defaultHoldTtlSeconds;

    public HoldResult holdSeat(Long seatId, String userEmail, String idempotencyKey, Integer ttlSeconds, String traceId) {
        if (userEmail == null || userEmail.isBlank()) {
            throw new IllegalArgumentException("userEmail is required");
        }
        String idemKey = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? idempotencyKey.trim()
                : UUID.randomUUID().toString();
        int effectiveTtl = (ttlSeconds != null && ttlSeconds > 0) ? ttlSeconds : defaultHoldTtlSeconds;

        Optional<Booking> replay = bookingRepository.findByIdempotencyKey(idemKey);
        if (replay.isPresent()) {
            return new HoldResult(HoldOutcome.REPLAYED, replay.get(), null, "Replayed existing hold");
        }

        if (preLockCheckEnabled.get()) {
            List<Map<String, Object>> snap = jdbcTemplate.queryForList(
                    "SELECT status FROM public.seats WHERE id = ?", seatId);
            if (snap.isEmpty()) {
                return new HoldResult(HoldOutcome.NOT_FOUND, null, null, "Seat not found");
            }
            if ("CONFIRMED".equals(snap.get(0).get("status"))) {
                return new HoldResult(HoldOutcome.CONFLICT, null, null, "Seat already confirmed");
            }
        }

        RLock lock = redisLockEnabled.get() ? redissonClient.getLock("lock:seat:" + seatId) : null;
        boolean locked = false;
        try {
            if (lock != null) {
                locked = lock.tryLock(5, 10, TimeUnit.SECONDS);
                if (!locked) {
                    return new HoldResult(HoldOutcome.BUSY, null, null, "Lock acquisition timeout");
                }
            }

            // Fencing token sourced from Postgres sequence so Redis restarts cannot regress tokens.
            Long fencingToken = jdbcTemplate.queryForObject("SELECT nextval('seat_fencing_seq')", Long.class);
            if (fencingToken == null) {
                throw new IllegalStateException("Failed to allocate fencing token");
            }

            return transactionTemplate.execute(status ->
                    holdInDb(seatId, userEmail.trim().toLowerCase(Locale.ROOT), idemKey, effectiveTtl, fencingToken, traceId)
            );
        } catch (DataIntegrityViolationException ex) {
            return bookingRepository.findByIdempotencyKey(idemKey)
                    .map(b -> new HoldResult(HoldOutcome.REPLAYED, b, null, "Replayed concurrent hold"))
                    .orElse(new HoldResult(HoldOutcome.CONFLICT, null, null, "Seat already held or confirmed"));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return new HoldResult(HoldOutcome.BUSY, null, null, "Interrupted while acquiring lock");
        } finally {
            if (lock != null && locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private HoldResult holdInDb(Long seatId, String userEmail, String idemKey, int ttlSeconds, Long fencingToken, String traceId) {
        // Lock order: 1) seats row FOR UPDATE
        List<Map<String, Object>> seats = jdbcTemplate.queryForList(
                "SELECT id, event_id, status, current_booking_id, last_fencing_token, version " +
                        "FROM public.seats WHERE id = ? FOR UPDATE",
                seatId
        );
        if (seats.isEmpty()) {
            return new HoldResult(HoldOutcome.NOT_FOUND, null, fencingToken, "Seat not found");
        }
        Map<String, Object> seat = seats.get(0);
        Long eventId = seat.get("event_id") != null ? ((Number) seat.get("event_id")).longValue() : null;
        long currentVersion = ((Number) seat.get("version")).longValue();

        // 2) Expire stale HELD booking rows inside the same short transaction and release seat ownership.
        List<Long> expiredIds = jdbcTemplate.queryForList(
                "UPDATE public.bookings " +
                        "SET status = 'EXPIRED', updated_at = clock_timestamp(), release_reason = 'EXPIRED_ON_REACQUIRE', version = version + 1 " +
                        "WHERE seat_id = ? AND status = 'HELD' AND expires_at <= clock_timestamp() " +
                        "RETURNING id",
                Long.class,
                seatId
        );

        String seatStatus = String.valueOf(seat.get("status"));
        for (Long expiredBookingId : expiredIds) {
            int released = jdbcTemplate.update(
                    "UPDATE public.seats " +
                            "SET status = 'AVAILABLE', is_reserved = FALSE, current_booking_id = NULL, version = version + 1 " +
                            "WHERE id = ? AND status = 'HELD' AND current_booking_id = ?",
                    seatId, expiredBookingId
            );
            if (released == 1) {
                seatStatus = "AVAILABLE";
                currentVersion++;
                writeOutbox(String.valueOf(seatId), "HOLD_EXPIRED", expiredBookingId, traceId);
            }
        }

        if (!"AVAILABLE".equals(seatStatus)) {
            return new HoldResult(HoldOutcome.CONFLICT, null, fencingToken, "Seat is currently " + seatStatus);
        }

        Map<String, Object> createdRow = jdbcTemplate.queryForMap(
                "INSERT INTO public.bookings " +
                        "(seat_id, event_id, user_email, status, idempotency_key, expires_at, trace_id, created_at, updated_at, version) " +
                        "VALUES (?, ?, ?, 'HELD', ?, clock_timestamp() + make_interval(secs => ?), ?, clock_timestamp(), clock_timestamp(), 0) " +
                        "RETURNING id, expires_at, created_at",
                seatId, eventId, userEmail, idemKey, ttlSeconds, traceId
        );
        Long bookingId = ((Number) createdRow.get("id")).longValue();

        int seatUpdated = jdbcTemplate.update(
                "UPDATE public.seats " +
                        "SET status = 'HELD', is_reserved = TRUE, current_booking_id = ?, last_fencing_token = ?, version = version + 1 " +
                        "WHERE id = ? AND status = 'AVAILABLE' AND last_fencing_token < ? AND version = ?",
                bookingId, fencingToken, seatId, fencingToken, currentVersion
        );
        if (seatUpdated != 1) {
            throw new DataIntegrityViolationException("Seat fencing token or version check rejected hold");
        }

        writeOutbox(String.valueOf(seatId), "SEAT_HELD", bookingId, traceId);
        Booking saved = bookingRepository.findById(bookingId).orElseThrow();
        return new HoldResult(HoldOutcome.HELD, saved, fencingToken, "Seat held");
    }

    public ConfirmResult confirmBooking(Long bookingId, String paymentTxRef, String traceId) {
        if (paymentTxRef == null || paymentTxRef.isBlank()) {
            throw new IllegalArgumentException("paymentTxRef is required");
        }
        String txRef = paymentTxRef.trim();

        // Read immutable seat_id first so every flow locks seats -> bookings consistently.
        List<Long> seatIds = jdbcTemplate.queryForList(
                "SELECT seat_id FROM public.bookings WHERE id = ?", Long.class, bookingId);
        if (seatIds.isEmpty()) {
            return new ConfirmResult(ConfirmOutcome.NOT_FOUND, null, null, "Booking not found");
        }
        Long seatId = seatIds.get(0);

        ConfirmResult dbResult = transactionTemplate.execute(status -> confirmInDb(seatId, bookingId, txRef, traceId));
        if (dbResult == null) {
            throw new IllegalStateException("Confirm transaction returned null");
        }

        // Trigger idempotent auto-refund outside the DB transaction so HTTP never holds row locks.
        if (dbResult.outcome() == ConfirmOutcome.CONFLICT_REFUND_NEEDED) {
            String refundOutcome = handleConflictRefund(bookingId, txRef, dbResult.message());
            return new ConfirmResult(ConfirmOutcome.CONFLICT_REFUNDED_OR_REVIEW, dbResult.booking(), refundOutcome, dbResult.message());
        }
        return dbResult;
    }

    private ConfirmResult confirmInDb(Long seatId, Long bookingId, String paymentTxRef, String traceId) {
        // Lock order: 1) seats row FOR UPDATE
        jdbcTemplate.queryForList("SELECT id FROM public.seats WHERE id = ? FOR UPDATE", seatId);

        // 2) bookings row FOR UPDATE BEFORE running conditional UPDATE with clock_timestamp()
        List<Map<String, Object>> lockedRows = jdbcTemplate.queryForList(
                "SELECT id, seat_id, status, payment_tx_ref, expires_at FROM public.bookings WHERE id = ? FOR UPDATE",
                bookingId
        );
        if (lockedRows.isEmpty()) {
            return new ConfirmResult(ConfirmOutcome.NOT_FOUND, null, null, "Booking not found");
        }

        // Separate statement after holding the row lock so clock_timestamp() evaluates post-lock time.
        int updated = jdbcTemplate.update(
                "UPDATE public.bookings " +
                        "SET status = 'CONFIRMED', payment_tx_ref = ?, confirmed_at = clock_timestamp(), " +
                        "updated_at = clock_timestamp(), version = version + 1 " +
                        "WHERE id = ? AND status = 'HELD' AND expires_at > clock_timestamp()",
                paymentTxRef, bookingId
        );

        if (updated == 1) {
            jdbcTemplate.update(
                    "UPDATE public.seats SET status = 'CONFIRMED', is_reserved = TRUE, version = version + 1 " +
                            "WHERE id = ? AND current_booking_id = ?",
                    seatId, bookingId
            );
            writeOutbox(String.valueOf(seatId), "BOOKING_CONFIRMED", bookingId, traceId);
            Booking confirmed = bookingRepository.findById(bookingId).orElseThrow();
            return new ConfirmResult(ConfirmOutcome.CONFIRMED, confirmed, null, "Booking confirmed");
        }

        // Re-read the locked booking row to distinguish duplicate success webhook from real conflict.
        Map<String, Object> after = jdbcTemplate.queryForMap(
                "SELECT status, payment_tx_ref FROM public.bookings WHERE id = ?", bookingId
        );
        String currentStatus = String.valueOf(after.get("status"));
        String existingTxRef = after.get("payment_tx_ref") != null ? String.valueOf(after.get("payment_tx_ref")) : null;

        if ("CONFIRMED".equals(currentStatus) && paymentTxRef.equals(existingTxRef)) {
            Booking same = bookingRepository.findById(bookingId).orElseThrow();
            return new ConfirmResult(ConfirmOutcome.ALREADY_CONFIRMED_SAME_PAYMENT, same, null,
                    "Duplicate success webhook ignored (idempotent no-op, zero refund)");
        }

        Booking conflicted = bookingRepository.findById(bookingId).orElseThrow();
        String reason = "Late or conflicting confirm (bookingStatus=" + currentStatus +
                ", existingTxRef=" + existingTxRef + ", incomingTxRef=" + paymentTxRef + ")";
        recordUniqueDriftIncident(bookingId, paymentTxRef, "LATE_OR_CONFLICT_CONFIRM", "OPEN", reason);
        return new ConfirmResult(ConfirmOutcome.CONFLICT_REFUND_NEEDED, conflicted, null, reason);
    }

    public boolean cancelBooking(Long bookingId, String traceId) {
        List<Long> seatIds = jdbcTemplate.queryForList(
                "SELECT seat_id FROM public.bookings WHERE id = ?", Long.class, bookingId);
        if (seatIds.isEmpty()) {
            return false;
        }
        Long seatId = seatIds.get(0);

        return Boolean.TRUE.equals(transactionTemplate.execute(status -> {
            jdbcTemplate.queryForList("SELECT id FROM public.seats WHERE id = ? FOR UPDATE", seatId);
            jdbcTemplate.queryForList("SELECT id FROM public.bookings WHERE id = ? FOR UPDATE", bookingId);
            int updated = jdbcTemplate.update(
                    "UPDATE public.bookings SET status = 'CANCELLED', release_reason = 'USER_CANCELLED', " +
                            "updated_at = clock_timestamp(), version = version + 1 " +
                            "WHERE id = ? AND status IN ('HELD', 'CONFIRMED')",
                    bookingId
            );
            if (updated == 1) {
                jdbcTemplate.update(
                        "UPDATE public.seats SET status = 'AVAILABLE', is_reserved = FALSE, current_booking_id = NULL, " +
                                "version = version + 1 WHERE id = ? AND current_booking_id = ?",
                        seatId, bookingId
                );
                writeOutbox(String.valueOf(seatId), "SEAT_RELEASED", bookingId, traceId);
                return true;
            }
            return false;
        }));
    }

    @Scheduled(fixedDelay = 5000)
    public void scheduledExpireDueHolds() {
        if (!expiryJobEnabled.get()) {
            return;
        }
        expireDueHolds();
    }

    public int expireDueHolds() {
        // Sort by seat_id ASC so concurrent batch expiry workers never deadlock.
        List<Map<String, Object>> due = jdbcTemplate.queryForList(
                "SELECT id, seat_id FROM public.bookings " +
                        "WHERE status = 'HELD' AND expires_at <= clock_timestamp() " +
                        "ORDER BY seat_id ASC LIMIT 100"
        );
        int expiredCount = 0;
        for (Map<String, Object> row : due) {
            Long bookingId = ((Number) row.get("id")).longValue();
            Long seatId = ((Number) row.get("seat_id")).longValue();
            Boolean expired = transactionTemplate.execute(status -> {
                jdbcTemplate.queryForList("SELECT id FROM public.seats WHERE id = ? FOR UPDATE", seatId);
                jdbcTemplate.queryForList("SELECT id FROM public.bookings WHERE id = ? FOR UPDATE", bookingId);
                int changed = jdbcTemplate.update(
                        "UPDATE public.bookings SET status = 'EXPIRED', release_reason = 'EXPIRY_JOB', " +
                                "updated_at = clock_timestamp(), version = version + 1 " +
                                "WHERE id = ? AND status = 'HELD' AND expires_at <= clock_timestamp()",
                        bookingId
                );
                if (changed == 1) {
                    jdbcTemplate.update(
                            "UPDATE public.seats SET status = 'AVAILABLE', is_reserved = FALSE, current_booking_id = NULL, " +
                                    "version = version + 1 WHERE id = ? AND status = 'HELD' AND current_booking_id = ?",
                            seatId, bookingId
                    );
                    writeOutbox(String.valueOf(seatId), "HOLD_EXPIRED", bookingId, null);
                    return true;
                }
                return false;
            });
            if (Boolean.TRUE.equals(expired)) {
                expiredCount++;
            }
        }
        return expiredCount;
    }

    private String handleConflictRefund(Long bookingId, String paymentTxRef, String details) {
        String refundKey = "refund:" + paymentTxRef;
        boolean refunded = paymentSagaClient.triggerIdempotentRefund(paymentTxRef, refundKey);
        String finalStatus = refunded ? "AUTO_REFUNDED" : "MANUAL_REVIEW";
        jdbcTemplate.update(
                "UPDATE public.drift_incidents SET status = ?, details = ?, updated_at = clock_timestamp() " +
                        "WHERE booking_id = ? AND payment_tx_ref = ? AND incident_type = 'LATE_OR_CONFLICT_CONFIRM'",
                finalStatus, details + " | refundStatus=" + finalStatus, bookingId, paymentTxRef
        );
        return finalStatus;
    }

    private void recordUniqueDriftIncident(Long bookingId, String txRef, String type, String status, String details) {
        if (driftRepository.findByBookingIdAndPaymentTxRefAndIncidentType(bookingId, txRef, type).isPresent()) {
            return;
        }
        DriftIncident incident = new DriftIncident();
        incident.setBookingId(bookingId);
        incident.setPaymentTxRef(txRef);
        incident.setIncidentType(type);
        incident.setStatus(status);
        incident.setDetails(details);
        try {
            driftRepository.saveAndFlush(incident);
        } catch (DataIntegrityViolationException ignored) {
            // Concurrent webhook/reconciler already created this incident.
        }
    }

    private void writeOutbox(String seatId, String eventStatus, Long bookingId, String traceId) {
        try {
            UUID eventId = UUID.randomUUID();
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("eventId", eventId.toString());
            payload.put("seatId", seatId);
            payload.put("bookingId", bookingId);
            payload.put("status", eventStatus);
            payload.put("traceId", traceId == null ? "" : traceId);
            payload.put("timestamp", Instant.now().toString());
            outboxRepository.save(OutboxEvent.builder()
                    .aggregateId(seatId)
                    .topic(TOPIC_TICKETING)
                    .payload(objectMapper.writeValueAsString(payload))
                    .status(OutboxEvent.OutboxStatus.PENDING)
                    .attempts(0)
                    .createdAt(Instant.now())
                    .nextRetryAt(Instant.now())
                    .build());
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize booking outbox event", e);
        }
    }

    public boolean isRedisLockEnabled() { return redisLockEnabled.get(); }
    public void setRedisLockEnabled(boolean enabled) { redisLockEnabled.set(enabled); }
    public boolean isPreLockCheckEnabled() { return preLockCheckEnabled.get(); }
    public void setPreLockCheckEnabled(boolean enabled) { preLockCheckEnabled.set(enabled); }
    public boolean isExpiryJobEnabled() { return expiryJobEnabled.get(); }
    public void setExpiryJobEnabled(boolean enabled) { expiryJobEnabled.set(enabled); }

    public enum HoldOutcome { HELD, REPLAYED, CONFLICT, BUSY, NOT_FOUND }
    public record HoldResult(HoldOutcome outcome, Booking booking, Long fencingToken, String message) {}

    public enum ConfirmOutcome { CONFIRMED, ALREADY_CONFIRMED_SAME_PAYMENT, CONFLICT_REFUND_NEEDED, CONFLICT_REFUNDED_OR_REVIEW, NOT_FOUND }
    public record ConfirmResult(ConfirmOutcome outcome, Booking booking, String refundStatus, String message) {}
}
