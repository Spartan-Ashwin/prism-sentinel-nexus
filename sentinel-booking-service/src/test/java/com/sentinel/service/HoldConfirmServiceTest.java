package com.sentinel.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.model.Booking;
import com.sentinel.repository.BookingRepository;
import com.sentinel.repository.DriftIncidentRepository;
import com.sentinel.repository.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RedissonClient;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class HoldConfirmServiceTest {

    @Mock private JdbcTemplate jdbcTemplate;
    @Mock private BookingRepository bookingRepository;
    @Mock private OutboxEventRepository outboxRepository;
    @Mock private DriftIncidentRepository driftRepository;
    @Mock private RedissonClient redissonClient;
    @Mock private TransactionTemplate transactionTemplate;
    @Mock private PaymentSagaClient paymentSagaClient;
    @Spy private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private HoldConfirmService service;

    @Test
    void duplicateSuccessWebhookWithSameTxRefReturnsNoOpWithoutRefund() {
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(null);
        });
        when(jdbcTemplate.queryForList(eq("SELECT seat_id FROM public.bookings WHERE id = ?"), eq(Long.class), eq(10L)))
                .thenReturn(List.of(100L));
        when(jdbcTemplate.queryForList(eq("SELECT id FROM public.seats WHERE id = ? FOR UPDATE"), eq(100L)))
                .thenReturn(List.of(Map.of("id", 100L)));
        when(jdbcTemplate.queryForList(startsWith("SELECT id, seat_id, status, payment_tx_ref, expires_at"), eq(10L)))
                .thenReturn(List.of(Map.of("id", 10L, "seat_id", 100L, "status", "CONFIRMED", "payment_tx_ref", "tx-same")));
        // Confirm update returns 0 rows because it was already confirmed.
        when(jdbcTemplate.update(startsWith("UPDATE public.bookings"), eq("tx-same"), eq(10L))).thenReturn(0);
        when(jdbcTemplate.queryForMap(eq("SELECT status, payment_tx_ref FROM public.bookings WHERE id = ?"), eq(10L)))
                .thenReturn(Map.of("status", "CONFIRMED", "payment_tx_ref", "tx-same"));

        Booking already = new Booking();
        already.setId(10L);
        already.setStatus(Booking.BookingStatus.CONFIRMED);
        already.setPaymentTxRef("tx-same");
        when(bookingRepository.findById(10L)).thenReturn(Optional.of(already));

        HoldConfirmService.ConfirmResult res = service.confirmBooking(10L, "tx-same", "trace-1");

        assertEquals(HoldConfirmService.ConfirmOutcome.ALREADY_CONFIRMED_SAME_PAYMENT, res.outcome());
        verify(paymentSagaClient, never()).triggerIdempotentRefund(any(), any());
        verify(driftRepository, never()).saveAndFlush(any());
    }

    @Test
    void expiredOrConflictingConfirmTriggersIdempotentAutoRefund() {
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(null);
        });
        when(jdbcTemplate.queryForList(eq("SELECT seat_id FROM public.bookings WHERE id = ?"), eq(Long.class), eq(11L)))
                .thenReturn(List.of(101L));
        when(jdbcTemplate.queryForList(eq("SELECT id FROM public.seats WHERE id = ? FOR UPDATE"), eq(101L)))
                .thenReturn(List.of(Map.of("id", 101L)));
        when(jdbcTemplate.queryForList(startsWith("SELECT id, seat_id, status, payment_tx_ref, expires_at"), eq(11L)))
                .thenReturn(List.of(Map.of("id", 11L, "seat_id", 101L, "status", "EXPIRED")));
        when(jdbcTemplate.update(startsWith("UPDATE public.bookings"), eq("tx-late"), eq(11L))).thenReturn(0);
        when(jdbcTemplate.queryForMap(eq("SELECT status, payment_tx_ref FROM public.bookings WHERE id = ?"), eq(11L)))
                .thenReturn(Map.of("status", "EXPIRED"));
        when(driftRepository.findByBookingIdAndPaymentTxRefAndIncidentType(11L, "tx-late", "LATE_OR_CONFLICT_CONFIRM"))
                .thenReturn(Optional.empty());
        when(paymentSagaClient.triggerIdempotentRefund("tx-late", "refund:tx-late")).thenReturn(true);

        Booking expired = new Booking();
        expired.setId(11L);
        expired.setStatus(Booking.BookingStatus.EXPIRED);
        when(bookingRepository.findById(11L)).thenReturn(Optional.of(expired));

        HoldConfirmService.ConfirmResult res = service.confirmBooking(11L, "tx-late", "trace-2");

        assertEquals(HoldConfirmService.ConfirmOutcome.CONFLICT_REFUNDED_OR_REVIEW, res.outcome());
        assertEquals("AUTO_REFUNDED", res.refundStatus());
        verify(paymentSagaClient).triggerIdempotentRefund("tx-late", "refund:tx-late");
    }
}
