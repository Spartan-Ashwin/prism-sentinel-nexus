package com.sentinel.service;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.EnabledIfDockerAvailable;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Live PostgreSQL Testcontainers verification for all 5 locked SQL invariants.
 */
@Testcontainers
@EnabledIfDockerAvailable
class BookingContractIT {

    private static final DockerImageName PG_IMAGE =
            DockerImageName.parse("quay.io/debezium/postgres:18").asCompatibleSubstituteFor("postgres");

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(PG_IMAGE)
            .withDatabaseName("sentinel_it")
            .withUsername("sentinel_it")
            .withPassword("sentinel_it_pw");

    @BeforeAll
    static void applyContractSchema() throws Exception {
        String sql;
        try (var in = BookingContractIT.class.getResourceAsStream("/db/schema-contract.sql")) {
            assertNotNull(in, "Missing /db/schema-contract.sql");
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection c = open(); Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    @Test
    void duplicateSuccessWebhookIsNoOpWithZeroRefund() throws Exception {
        long seatId = insertSeat("IT-DUP-1");
        long bookingId = holdSeat(seatId, "dup@it.local", "it-dup-1", 60);

        assertEquals("CONFIRMED", confirmBooking(bookingId, "tx-it-dup"));
        assertEquals("NO_OP_SAME_TX", confirmBooking(bookingId, "tx-it-dup"));
        assertEquals(0, countDrift(bookingId));
    }

    @Test
    void expiredHoldReacquireReleasesSeatInSameTransaction() throws Exception {
        long seatId = insertSeat("IT-EXP-1");
        long b1 = holdSeat(seatId, "a@it.local", "it-exp-a", 1);
        Thread.sleep(1300);

        long b2 = holdSeat(seatId, "b@it.local", "it-exp-b", 60);
        try (Connection c = open()) {
            assertEquals("EXPIRED", queryString(c, "SELECT status FROM public.bookings WHERE id = ?", b1));
            assertEquals("HELD", queryString(c, "SELECT status FROM public.bookings WHERE id = ?", b2));
            assertEquals(b2, queryLong(c, "SELECT current_booking_id FROM public.seats WHERE id = ?", seatId));
        }
    }

    @Test
    void clockTimestampRejectsLateConfirmAfterRowLockWait() throws Exception {
        long seatId = insertSeat("IT-CLK-1");
        long bookingId = holdSeat(seatId, "clk@it.local", "it-clk-1", 1);

        ExecutorService pool = Executors.newSingleThreadExecutor();
        CountDownLatch locked = new CountDownLatch(1);
        Future<?> holder = pool.submit(() -> {
            try (Connection c = open()) {
                c.setAutoCommit(false);
                try (PreparedStatement ps = c.prepareStatement("SELECT id FROM public.bookings WHERE id = ? FOR UPDATE")) {
                    ps.setLong(1, bookingId);
                    ps.executeQuery().close();
                }
                locked.countDown();
                Thread.sleep(1500);
                c.rollback();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        locked.await();
        String outcome = confirmBooking(bookingId, "tx-it-late");
        holder.get();
        pool.shutdown();

        assertEquals("CONFLICT", outcome);
    }

    @Test
    void staleFencingTokenReturnsZeroRowsWithoutVersionCheck() throws Exception {
        long seatId = insertSeat("IT-FEN-1");
        try (Connection c = open(); PreparedStatement ps = c.prepareStatement(
                "INSERT INTO demo_unguarded.seats (id, status, last_fencing_token, version) VALUES (?, 'AVAILABLE', 0, 0)")) {
            ps.setLong(1, seatId);
            ps.executeUpdate();
        }
        assertEquals(1, writeFencingOnly(seatId, 11L));
        assertEquals(0, writeFencingOnly(seatId, 10L));
    }

    @Test
    void partialUniqueIndexBlocksDuplicateActiveInsert() throws Exception {
        long seatId = insertSeat("IT-UQ-1");
        holdSeat(seatId, "first@it.local", "it-uq-1", 60);

        SQLException ex = assertThrows(SQLException.class, () -> {
            try (Connection c = open(); PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO public.bookings (seat_id, user_email, status, idempotency_key, expires_at) " +
                            "VALUES (?, 'second@it.local', 'HELD', 'it-uq-2', clock_timestamp() + interval '60 seconds')")) {
                ps.setLong(1, seatId);
                ps.executeUpdate();
            }
        });
        assertEquals("23505", ex.getSQLState());
    }

    private long insertSeat(String seatNo) throws SQLException {
        try (Connection c = open(); PreparedStatement ps = c.prepareStatement(
                "INSERT INTO public.seats (seat_number, event_name, price, status, is_reserved, last_fencing_token, version) " +
                        "VALUES (?, 'IT Concert', 150.00, 'AVAILABLE', false, 0, 0) RETURNING id")) {
            ps.setString(1, seatNo);
            ResultSet rs = ps.executeQuery();
            rs.next();
            return rs.getLong(1);
        }
    }

    private long holdSeat(long seatId, String email, String key, int ttlSec) throws SQLException {
        try (Connection c = open()) {
            c.setAutoCommit(false);
            long token = queryLong(c, "SELECT nextval('seat_fencing_seq')", null);
            long version;
            String seatStatus;
            try (PreparedStatement ps = c.prepareStatement("SELECT status, version FROM public.seats WHERE id = ? FOR UPDATE")) {
                ps.setLong(1, seatId);
                ResultSet rs = ps.executeQuery();
                rs.next();
                seatStatus = rs.getString(1);
                version = rs.getLong(2);
            }
            try (PreparedStatement exp = c.prepareStatement(
                    "UPDATE public.bookings SET status='EXPIRED', updated_at=clock_timestamp(), version=version+1 " +
                            "WHERE seat_id=? AND status='HELD' AND expires_at <= clock_timestamp() RETURNING id")) {
                exp.setLong(1, seatId);
                ResultSet rs = exp.executeQuery();
                while (rs.next()) {
                    long expiredId = rs.getLong(1);
                    try (PreparedStatement rel = c.prepareStatement(
                            "UPDATE public.seats SET status='AVAILABLE', is_reserved=false, current_booking_id=NULL, version=version+1 " +
                                    "WHERE id=? AND status='HELD' AND current_booking_id=?")) {
                        rel.setLong(1, seatId);
                        rel.setLong(2, expiredId);
                        if (rel.executeUpdate() == 1) {
                            seatStatus = "AVAILABLE";
                            version++;
                        }
                    }
                }
            }
            assertEquals("AVAILABLE", seatStatus);
            long bookingId;
            try (PreparedStatement ins = c.prepareStatement(
                    "INSERT INTO public.bookings (seat_id, user_email, status, idempotency_key, expires_at, created_at, updated_at, version) " +
                            "VALUES (?, ?, 'HELD', ?, clock_timestamp() + make_interval(secs => ?), clock_timestamp(), clock_timestamp(), 0) RETURNING id")) {
                ins.setLong(1, seatId);
                ins.setString(2, email);
                ins.setString(3, key);
                ins.setInt(4, ttlSec);
                ResultSet rs = ins.executeQuery();
                rs.next();
                bookingId = rs.getLong(1);
            }
            try (PreparedStatement upd = c.prepareStatement(
                    "UPDATE public.seats SET status='HELD', is_reserved=true, current_booking_id=?, last_fencing_token=?, version=version+1 " +
                            "WHERE id=? AND status='AVAILABLE' AND last_fencing_token < ? AND version=?")) {
                upd.setLong(1, bookingId);
                upd.setLong(2, token);
                upd.setLong(3, seatId);
                upd.setLong(4, token);
                upd.setLong(5, version);
                assertEquals(1, upd.executeUpdate());
            }
            c.commit();
            return bookingId;
        }
    }

    private String confirmBooking(long bookingId, String txRef) throws SQLException {
        try (Connection c = open()) {
            c.setAutoCommit(false);
            long seatId = queryLong(c, "SELECT seat_id FROM public.bookings WHERE id = ?", bookingId);
            try (PreparedStatement s = c.prepareStatement("SELECT id FROM public.seats WHERE id = ? FOR UPDATE")) {
                s.setLong(1, seatId);
                s.executeQuery().close();
            }
            try (PreparedStatement b = c.prepareStatement("SELECT id FROM public.bookings WHERE id = ? FOR UPDATE")) {
                b.setLong(1, bookingId);
                b.executeQuery().close();
            }
            int updated;
            try (PreparedStatement u = c.prepareStatement(
                    "UPDATE public.bookings SET status='CONFIRMED', payment_tx_ref=?, confirmed_at=clock_timestamp(), updated_at=clock_timestamp(), version=version+1 " +
                            "WHERE id=? AND status='HELD' AND expires_at > clock_timestamp()")) {
                u.setString(1, txRef);
                u.setLong(2, bookingId);
                updated = u.executeUpdate();
            }
            if (updated == 1) {
                try (PreparedStatement us = c.prepareStatement(
                        "UPDATE public.seats SET status='CONFIRMED', is_reserved=true, version=version+1 WHERE id=? AND current_booking_id=?")) {
                    us.setLong(1, seatId);
                    us.setLong(2, bookingId);
                    us.executeUpdate();
                }
                c.commit();
                return "CONFIRMED";
            }
            try (PreparedStatement re = c.prepareStatement("SELECT status, payment_tx_ref FROM public.bookings WHERE id = ?")) {
                re.setLong(1, bookingId);
                ResultSet rs = re.executeQuery();
                rs.next();
                if ("CONFIRMED".equals(rs.getString(1)) && txRef.equals(rs.getString(2))) {
                    c.commit();
                    return "NO_OP_SAME_TX";
                }
            }
            try (PreparedStatement inc = c.prepareStatement(
                    "INSERT INTO public.drift_incidents (booking_id, payment_tx_ref, incident_type, status, details) " +
                            "VALUES (?, ?, 'LATE_OR_CONFLICT_CONFIRM', 'OPEN', 'it-conflict') ON CONFLICT DO NOTHING")) {
                inc.setLong(1, bookingId);
                inc.setString(2, txRef);
                inc.executeUpdate();
            }
            c.commit();
            return "CONFLICT";
        }
    }

    private int writeFencingOnly(long seatId, long token) throws SQLException {
        try (Connection c = open(); PreparedStatement ps = c.prepareStatement(
                "UPDATE demo_unguarded.seats SET status='HELD', last_fencing_token=? WHERE id=? AND last_fencing_token < ?")) {
            ps.setLong(1, token);
            ps.setLong(2, seatId);
            ps.setLong(3, token);
            return ps.executeUpdate();
        }
    }

    private int countDrift(long bookingId) throws SQLException {
        try (Connection c = open(); PreparedStatement ps = c.prepareStatement(
                "SELECT COUNT(*) FROM public.drift_incidents WHERE booking_id = ?")) {
            ps.setLong(1, bookingId);
            ResultSet rs = ps.executeQuery();
            rs.next();
            return rs.getInt(1);
        }
    }

    private static Connection open() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static String queryString(Connection c, String sql, long id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setLong(1, id);
            ResultSet rs = ps.executeQuery();
            rs.next();
            return rs.getString(1);
        }
    }

    private static long queryLong(Connection c, String sql, Long id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            if (id != null) ps.setLong(1, id);
            ResultSet rs = ps.executeQuery();
            rs.next();
            return rs.getLong(1);
        }
    }
}
