package com.sentinel.service;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

/**
 * Isolated Race Lab operations running strictly against the throwaway demo_unguarded schema.
 * public schema constraints (uq_active_booking_per_seat, @Version, last_fencing_token) are never touched.
 */
@Service
@RequiredArgsConstructor
public class RaceLabDemoService {

    private final JdbcTemplate jdbcTemplate;

    @Transactional
    public void resetDemoSeat(Long seatId) {
        jdbcTemplate.update("DELETE FROM demo_unguarded.bookings WHERE seat_id = ?", seatId);
        jdbcTemplate.update(
                "INSERT INTO demo_unguarded.seats (id, status, current_booking_id, last_fencing_token, version) " +
                        "VALUES (?, 'AVAILABLE', NULL, 0, 0) " +
                        "ON CONFLICT (id) DO UPDATE SET status = 'AVAILABLE', current_booking_id = NULL, last_fencing_token = 0, version = 0",
                seatId
        );
    }

    /**
     * NO_GUARDS mode: demonstrates double booking when Redis lock, @Version, fencing, and unique index are all absent.
     */
    @Transactional
    public boolean bookNoGuards(Long seatId, String userEmail) {
        List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                "SELECT status FROM demo_unguarded.seats WHERE id = ?", seatId);
        if (rows.isEmpty()) {
            resetDemoSeat(seatId);
        } else if (!"AVAILABLE".equals(rows.get(0).get("status"))) {
            return false;
        }
        jdbcTemplate.update(
                "INSERT INTO demo_unguarded.bookings (seat_id, user_email, status, fencing_token) VALUES (?, ?, 'HELD', 0)",
                seatId, userEmail
        );
        jdbcTemplate.update("UPDATE demo_unguarded.seats SET status = 'HELD' WHERE id = ?", seatId);
        return true;
    }

    /**
     * FENCING_ONLY mode: version check intentionally omitted so the fencing token check alone rejects stale writes.
     */
    @Transactional
    public int writeWithFencingOnly(Long seatId, long fencingToken, String userEmail) {
        int updated = jdbcTemplate.update(
                "UPDATE demo_unguarded.seats " +
                        "SET status = 'HELD', last_fencing_token = ? " +
                        "WHERE id = ? AND last_fencing_token < ?",
                fencingToken, seatId, fencingToken
        );
        if (updated == 1) {
            jdbcTemplate.update(
                    "INSERT INTO demo_unguarded.bookings (seat_id, user_email, status, fencing_token) VALUES (?, ?, 'HELD', ?)",
                    seatId, userEmail, fencingToken
            );
        }
        return updated;
    }

    public Map<String, Object> inspectDemoSeat(Long seatId) {
        Integer bookingCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM demo_unguarded.bookings WHERE seat_id = ?", Integer.class, seatId);
        List<Map<String, Object>> seat = jdbcTemplate.queryForList(
                "SELECT * FROM demo_unguarded.seats WHERE id = ?", seatId);
        return Map.of(
                "schema", "demo_unguarded",
                "seatId", seatId,
                "activeBookingsCreated", bookingCount == null ? 0 : bookingCount,
                "doubleBooked", bookingCount != null && bookingCount > 1,
                "seat", seat.isEmpty() ? Map.of() : seat.get(0)
        );
    }
}
