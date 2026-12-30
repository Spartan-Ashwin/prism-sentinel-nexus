package com.nexus.prism.command.api;

import com.nexus.prism.command.domain.Event;
import com.nexus.prism.command.repository.EventRepository;
import com.nexus.prism.command.service.SentinelIngestor;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/demo")
@RequiredArgsConstructor
public class CommandDemoController {

    private final SentinelIngestor sentinelIngestor;
    private final EventRepository eventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${demo.mode:false}")
    private boolean demoMode;

    @GetMapping("/state")
    public Map<String, Object> state() {
        return Map.of(
                "demoMode", demoMode,
                "failNextCount", sentinelIngestor.getFailNextCount(),
                "duplicatesSkipped", sentinelIngestor.getDuplicatesSkipped(),
                "totalEvents", eventRepository.count()
        );
    }

    @PostMapping("/fail-next")
    public ResponseEntity<?> failNext(@RequestParam int count) {
        if (!demoMode) return demoDisabled();
        sentinelIngestor.setFailNextCount(count);
        return ResponseEntity.ok(Map.of("failNextCount", sentinelIngestor.getFailNextCount()));
    }

    @PostMapping("/duplicate")
    public ResponseEntity<?> sendDuplicate(@RequestParam String seatId, @RequestBody String payload) {
        if (!demoMode) return demoDisabled();
        kafkaTemplate.send("sentinel.public.ticketing", seatId, payload);
        return ResponseEntity.ok(Map.of("sent", true, "seatId", seatId));
    }

    @GetMapping("/events")
    public List<Event> listAllEvents() {
        return eventRepository.findAll();
    }

    private ResponseEntity<Map<String, String>> demoDisabled() {
        return ResponseEntity.status(HttpStatus.FORBIDDEN)
                .body(Map.of("code", "DEMO_MODE_DISABLED", "error", "Enable DEMO_MODE=true"));
    }
}
