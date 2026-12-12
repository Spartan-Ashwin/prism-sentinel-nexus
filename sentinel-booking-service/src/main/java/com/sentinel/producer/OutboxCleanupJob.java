package com.sentinel.producer;

import com.sentinel.model.OutboxEvent;
import com.sentinel.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxCleanupJob {

    private final OutboxEventRepository outboxRepository;

    @Value("${outbox.cleanup.retention:7d}")
    private Duration retention;

    @Scheduled(fixedDelayString = "${outbox.cleanup.interval-ms:3600000}")
    public void purgePublishedEvents() {
        Instant cutoff = Instant.now().minus(retention);
        int deleted = outboxRepository.deleteOldByStatus(OutboxEvent.OutboxStatus.PUBLISHED, cutoff);
        if (deleted > 0) {
            log.info("Purged {} PUBLISHED outbox rows older than {}", deleted, cutoff);
        }
    }
}