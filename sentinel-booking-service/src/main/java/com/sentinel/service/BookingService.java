package com.sentinel.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.dto.TicketSoldEvent;
import com.sentinel.exception.SeatNotFoundException;
import com.sentinel.model.OutboxEvent;
import com.sentinel.model.Seat;
import com.sentinel.repository.OutboxEventRepository;
import com.sentinel.repository.SeatRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class BookingService {

    private final SeatRepository seatRepository;
    private final OutboxEventRepository outboxRepository;
    private final RedissonClient redissonClient;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;

    private static final long LOCK_WAIT_TIME = 5;
    private static final long LOCK_LEASE_TIME = 10;
    private static final String TOPIC_TICKETING = "sentinel.public.ticketing";

    public ReservationResult reserveSeat(Long seatId) {
        // Fast reject before hitting Redis so already-sold seats don't pile up on the lock.
        // reserveInDb still re-checks inside the lock to stay authoritative under races.
        Seat snapshot = seatRepository.findById(seatId)
                .orElseThrow(() -> new SeatNotFoundException("Seat ID not found: " + seatId));
        if (snapshot.isReserved()) {
            return ReservationResult.ALREADY_RESERVED;
        }

        final String lockKey = "lock:seat:" + seatId;
        final RLock lock = redissonClient.getLock(lockKey);

        try {
            if (!lock.tryLock(LOCK_WAIT_TIME, LOCK_LEASE_TIME, TimeUnit.SECONDS)) {
                log.warn("Acquisition timeout for SeatID: {}", seatId);
                return ReservationResult.SYSTEM_BUSY;
            }

            try {
                // TransactionTemplate guarantees both Seat and OutboxEvent commit before unlock.
                Boolean committed = transactionTemplate.execute(status -> reserveInDb(seatId));
                return Boolean.TRUE.equals(committed)
                        ? ReservationResult.SUCCESS
                        : ReservationResult.ALREADY_RESERVED;
            } finally {
                if (lock.isHeldByCurrentThread()) {
                    lock.unlock();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Thread interrupted during reservation for SeatID: {}", seatId);
            return ReservationResult.SYSTEM_BUSY;
        } catch (ObjectOptimisticLockingFailureException e) {
            log.warn("Optimistic locking conflict for SeatID: {}", seatId);
            return ReservationResult.ALREADY_RESERVED;
        }
    }

    private boolean reserveInDb(Long seatId) {
        return seatRepository.findById(seatId)
                .map(seat -> {
                    if (seat.isReserved()) {
                        return false;
                    }
                    seat.setReserved(true);
                    seatRepository.save(seat);

                    TicketSoldEvent event = TicketSoldEvent.create(seatId);
                    OutboxEvent outbox = OutboxEvent.builder()
                            .aggregateId(String.valueOf(seatId))
                            .topic(TOPIC_TICKETING)
                            .payload(serializeEvent(event))
                            .status(OutboxEvent.OutboxStatus.PENDING)
                            .attempts(0)
                            .createdAt(Instant.now())
                            .build();
                    outboxRepository.save(outbox);

                    log.info("Reservation and outbox event persisted for SeatID: {}", seatId);
                    return true;
                })
                .orElseThrow(() -> new SeatNotFoundException("Seat ID not found: " + seatId));
    }

    private String serializeEvent(TicketSoldEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize TicketSoldEvent for SeatID: " + event.seatId(), e);
        }
    }
}