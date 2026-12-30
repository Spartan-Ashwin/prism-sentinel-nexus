package com.nexus.prism.command.service;

import com.nexus.prism.command.repository.ProcessedEventRepository;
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
public class ProcessedEventCleanupJob {

    private final ProcessedEventRepository processedEventRepository;

    // Keep longer than Kafka/DLT replay windows so aged-out keys can't allow duplicate replays.
    @Value("${idempotency.cleanup.retention:7d}")
    private Duration retention;

    @Scheduled(fixedDelayString = "${idempotency.cleanup.interval-ms:3600000}")
    public void purgeOldProcessedEvents() {
        Instant cutoff = Instant.now().minus(retention);
        int deleted = processedEventRepository.deleteOlderThan(cutoff);
        if (deleted > 0) {
            log.info("Purged {} processed_events rows older than {}", deleted, cutoff);
        }
    }
}