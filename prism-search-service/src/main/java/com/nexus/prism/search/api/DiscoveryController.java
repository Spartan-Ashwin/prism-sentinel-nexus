package com.nexus.prism.search.api;

import com.nexus.prism.search.document.EventDocument;
import com.nexus.prism.search.repository.EventSearchRepository;
import com.nexus.prism.search.service.DiscoveryService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;

@RestController
@RequestMapping("/api/v1/discovery")
@RequiredArgsConstructor
public class DiscoveryController {

    private final DiscoveryService discoveryService;
    private final EventSearchRepository searchRepository;
    private final com.fasterxml.jackson.databind.ObjectMapper objectMapper;

    @Value("${sentinel.booking.url:http://localhost:8080}")
    private String bookingServiceUrl;

    @PostMapping("/search")
    public ResponseEntity<SearchResponse> search(@RequestBody DiscoveryRequest request) {
        return ResponseEntity.ok(discoveryService.discover(request));
    }

    @GetMapping("/activity")
    public ResponseEntity<Iterable<EventDocument>> activityFeed() {
        return ResponseEntity.ok(searchRepository.findAll());
    }

    /**
     * Tier-1 safe read-model drift repair: rebuilds event search documents from Sentinel Postgres truth.
     */
    @PostMapping("/reindex")
    public ResponseEntity<Map<String, Object>> reindexFromCatalog() {
        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(bookingServiceUrl + "/api/v1/events"))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
            HttpResponse<String> res = client.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() != 200) {
                return ResponseEntity.status(res.statusCode())
                        .body(Map.of("reindexed", 0, "error", "Failed to fetch events catalog"));
            }
            var root = objectMapper.readTree(res.body());
            int count = 0;
            for (var item : root) {
                UUID deterministicId = UUID.nameUUIDFromBytes(("catalog-event-" + item.path("id").asText()).getBytes());
                EventDocument doc = EventDocument.builder()
                        .id(deterministicId)
                        .title(item.path("name").asText())
                        .category(item.path("category").asText("CONCERT"))
                        .status("ACTIVE")
                        .metadata(Map.of(
                                "eventId", item.path("id").asLong(),
                                "venue", item.path("venue").asText(""),
                                "eventDate", item.path("eventDate").asText(""),
                                "totalSeats", item.path("totalSeats").asInt(),
                                "seatsLeft", item.path("seatsLeft").asInt()
                        ))
                        .build();
                searchRepository.save(doc);
                count++;
            }
            return ResponseEntity.ok(Map.of("reindexed", count, "source", "sentinel-postgres"));
        } catch (Exception ex) {
            return ResponseEntity.internalServerError()
                    .body(Map.of("reindexed", 0, "error", ex.getMessage()));
        }
    }
}
