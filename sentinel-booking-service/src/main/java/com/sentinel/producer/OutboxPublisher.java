package com.sentinel.producer;

import com.sentinel.model.OutboxEvent;
import com.sentinel.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Pageable;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxEventRepository outboxRepository;
    private final BookingEventProducer eventProducer;

    @Value("${outbox.max-attempts:8}")
    private int maxAttempts;

    private volatile boolean paused = false;

    public boolean isPaused() {
        return paused;
    }

    public void setPaused(boolean paused) {
        this.paused = paused;
    }

    @Scheduled(fixedDelay = 1000)
    public void publishPendingEvents() {
        if (paused) {
            return;
        }
        List<OutboxEvent> ready = outboxRepository.findReadyToPublish(
                OutboxEvent.OutboxStatus.PENDING,
                Instant.now(),
                Pageable.ofSize(50)
        );
        if (ready.isEmpty()) {
            return;
        }

        // Kept outside a wrapping @Transactional so slow broker calls don't hold a DB connection open.
        for (OutboxEvent event : ready) {
            try {
                eventProducer.publishSync(event.getTopic(), event.getAggregateId(), event.getPayload());
                event.setStatus(OutboxEvent.OutboxStatus.PUBLISHED);
                event.setPublishedAt(Instant.now());
                event.setLastError(null);
                outboxRepository.save(event);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Outbox relay interrupted while publishing event {}", event.getId());
                break;
            } catch (Exception e) {
                int attempts = event.getAttempts() + 1;
                event.setAttempts(attempts);
                event.setLastError(e.getMessage());

                if (attempts >= maxAttempts) {
                    event.setStatus(OutboxEvent.OutboxStatus.FAILED);
                    outboxRepository.save(event);
                    log.error("Outbox event {} for SeatID: {} exceeded {} attempts; marked FAILED.",
                            event.getId(), event.getAggregateId(), maxAttempts, e);
                    continue;
                }

                // Exponential backoff (5s, 10s, 20s, 40s, 60s...) so short outages don't burn retries.
                long delaySeconds = Math.min(60L, 5L * (1L << Math.min(attempts - 1, 10)));
                event.setNextRetryAt(Instant.now().plusSeconds(delaySeconds));
                outboxRepository.save(event);
                log.error("Outbox publish failed for SeatID: {} (attempt {}/{}). Next retry in {}s.",
                        event.getAggregateId(), attempts, maxAttempts, delaySeconds, e);
                break;
            }
        }
    }
}