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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
@RequiredArgsConstructor
public class SentinelIngestor {

    private final EventRepository eventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    private final AtomicInteger failNextCount = new AtomicInteger(0);
    private final AtomicLong duplicatesSkipped = new AtomicLong(0);

    @Transactional
    @KafkaListener(topics = "sentinel.public.ticketing", groupId = "prism-ingest-group")
    public void ingestSentinelSignal(@Payload String message,
                                     @Header(KafkaHeaders.RECEIVED_KEY) String seatId) throws JsonProcessingException {
        int remaining = failNextCount.getAndUpdate(v -> v > 0 ? v - 1 : 0);
        if (remaining > 0) {
            throw new IllegalStateException("Simulated consumer failure (" + (remaining - 1) + " remaining)");
        }

        JsonNode root = objectMapper.readTree(message);
        String rawEventId = root.path("eventId").asText("");
        if (rawEventId.isBlank()) {
            throw new IllegalArgumentException("Missing eventId in ticketing payload");
        }
        UUID eventId = UUID.fromString(rawEventId);

        if (processedEventRepository.claimIfAbsent(eventId) == 0) {
            duplicatesSkipped.incrementAndGet();
            log.info("Duplicate event skipped. EventID: {}, Seat: {}", eventId, seatId);
            return;
        }

        String status = root.path("status").asText("UNKNOWN");
        String timestamp = root.path("timestamp").asText();
        String bookingId = root.path("bookingId").asText("");

        Event prismEvent = Event.builder()
                .title("Seat Reservation: " + seatId + " (" + status + ")")
                .category("ACTIVITY")
                .status(Event.EventStatus.RECEIVED)
                .metadata(Map.of(
                        "source", "SENTINEL",
                        "external_event_id", eventId.toString(),
                        "external_status", status,
                        "seat_id", seatId,
                        "booking_id", bookingId,
                        "occurred_at", timestamp
                ))
                .build();

        eventRepository.save(prismEvent);
    }

    public int getFailNextCount() { return failNextCount.get(); }
    public void setFailNextCount(int count) { failNextCount.set(Math.max(0, count)); }
    public long getDuplicatesSkipped() { return duplicatesSkipped.get(); }
}
