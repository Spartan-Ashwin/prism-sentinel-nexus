package com.sentinel.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.exception.SeatNotFoundException;
import com.sentinel.model.OutboxEvent;
import com.sentinel.model.Seat;
import com.sentinel.repository.OutboxEventRepository;
import com.sentinel.repository.SeatRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class BookingServiceTest {

    @Mock
    private SeatRepository seatRepository;

    @Mock
    private OutboxEventRepository outboxRepository;

    @Mock
    private RedissonClient redissonClient;

    @Mock
    private RLock lock;

    @Mock
    private TransactionTemplate transactionTemplate;

    private BookingService bookingService;

    @BeforeEach
    void setUp() {
        bookingService = new BookingService(
                seatRepository,
                outboxRepository,
                redissonClient,
                transactionTemplate,
                new ObjectMapper().findAndRegisterModules()
        );
    }

    @Test
    void reserveSeat_returnsAlreadyReservedWithoutAcquiringLock_whenFastPathSeesSoldSeat() {
        Seat reservedSeat = new Seat();
        reservedSeat.setReserved(true);
        when(seatRepository.findById(18L)).thenReturn(Optional.of(reservedSeat));

        ReservationResult result = bookingService.reserveSeat(18L);

        assertEquals(ReservationResult.ALREADY_RESERVED, result);
        verifyNoInteractions(redissonClient, outboxRepository);
    }

    @Test
    void reserveSeat_throwsNotFound_whenSeatDoesNotExist() {
        when(seatRepository.findById(999L)).thenReturn(Optional.empty());

        assertThrows(SeatNotFoundException.class, () -> bookingService.reserveSeat(999L));
        verifyNoInteractions(redissonClient, outboxRepository);
    }

    @Test
    void reserveSeat_returnsSystemBusy_whenLockAcquisitionTimesOut() throws InterruptedException {
        Seat availableSeat = new Seat();
        availableSeat.setReserved(false);
        when(seatRepository.findById(10L)).thenReturn(Optional.of(availableSeat));
        when(redissonClient.getLock("lock:seat:10")).thenReturn(lock);
        when(lock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(false);

        ReservationResult result = bookingService.reserveSeat(10L);

        assertEquals(ReservationResult.SYSTEM_BUSY, result);
        verify(lock, never()).unlock();
        verifyNoInteractions(outboxRepository);
    }

    @Test
    void reserveSeat_persistsSeatAndOutboxAndUnlocks_onSuccess() throws InterruptedException {
        Seat availableSeat = new Seat();
        availableSeat.setReserved(false);

        when(seatRepository.findById(7L)).thenReturn(Optional.of(availableSeat));
        when(redissonClient.getLock("lock:seat:7")).thenReturn(lock);
        when(lock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(transactionTemplate.execute(any())).thenAnswer(invocation -> {
            TransactionCallback<Boolean> callback = invocation.getArgument(0);
            return callback.doInTransaction(mock(TransactionStatus.class));
        });

        ReservationResult result = bookingService.reserveSeat(7L);

        assertEquals(ReservationResult.SUCCESS, result);
        assertTrue(availableSeat.isReserved());

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent saved = outboxCaptor.getValue();
        assertEquals("7", saved.getAggregateId());
        assertEquals("sentinel.public.ticketing", saved.getTopic());
        assertEquals(OutboxEvent.OutboxStatus.PENDING, saved.getStatus());

        verify(lock).unlock();
    }
}
