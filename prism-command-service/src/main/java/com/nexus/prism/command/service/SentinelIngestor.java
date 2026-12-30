package com.nexus.prism.command.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nexus.prism.command.domain.Event;
import com.nexus.prism.command.repository.EventRepository;
import com.nexus.prism.command.repository.ProcessedEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class SentinelIngestor {

    private final EventRepository eventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    @KafkaListener(topics = "sentinel.public.ticketing", groupId = "prism-ingest-group")
    public void ingestSentinelSignal(@Payload String message,
                                     @Header(KafkaHeaders.RECEIVED_KEY) String seatId) throws JsonProcessingException {
        JsonNode root = objectMapper.readTree(message);

        String rawEventId = root.path("eventId").asText("");
        if (rawEventId.isBlank()) {
            throw new IllegalArgumentException("Missing eventId in TicketSoldEvent payload");
        }
        UUID eventId = UUID.fromString(rawEventId);

        // Atomic deduplication in the same transaction as the Event insert;
        // ON CONFLICT DO NOTHING returns 0 on redelivery without marking the Hibernate session rollback-only.
        if (processedEventRepository.claimIfAbsent(eventId) == 0) {
            log.info("Duplicate event skipped. EventID: {}, Seat: {}", eventId, seatId);
            return;
        }

        log.info("⚡ [Prism] Signal Received for Seat: {} (EventID: {})", seatId, eventId);

        String status = root.path("status").asText("UNKNOWN");
        String timestamp = root.path("timestamp").asText();

        Event prismEvent = Event.builder()
                .title("Seat Reservation: " + seatId)
                .category("TICKETING")
                .status(Event.EventStatus.RECEIVED)
                .metadata(Map.of(
                        "source", "SENTINEL",
                        "external_event_id", eventId.toString(),
                        "external_status", status,
                        "seat_id", seatId,
                        "occurred_at", timestamp
                ))
                .build();

        eventRepository.save(prismEvent);
        log.info("💾 [Prism] Signal persisted. Event ID: {}", prismEvent.getId());
    }
}