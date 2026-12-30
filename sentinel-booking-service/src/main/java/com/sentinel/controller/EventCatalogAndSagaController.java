package com.sentinel.controller;

import com.sentinel.model.Booking;
import com.sentinel.model.Event;
import com.sentinel.model.OutboxEvent;
import com.sentinel.model.Seat;
import com.sentinel.producer.OutboxPublisher;
import com.sentinel.repository.BookingRepository;
import com.sentinel.repository.DriftIncidentRepository;
import com.sentinel.repository.EventRepository;
import com.sentinel.repository.OutboxEventRepository;
import com.sentinel.repository.SeatRepository;
import com.sentinel.service.HoldConfirmService;
import com.sentinel.service.RaceLabDemoService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class EventCatalogAndSagaController {

    private final EventRepository eventRepository;
    private final SeatRepository seatRepository;
    private final BookingRepository bookingRepository;
    private final OutboxEventRepository outboxRepository;
    private final DriftIncidentRepository driftRepository;
    private final HoldConfirmService holdConfirmService;
    private final RaceLabDemoService raceLabDemoService;
    private final OutboxPublisher outboxPublisher;
    private final JdbcTemplate jdbcTemplate;

    @Value("${demo.mode:false}")
    private boolean demoMode;

    @GetMapping("/events")
    public List<Map<String, Object>> listEvents() {
        List<Event> events = eventRepository.findAll();
        List<Map<String, Object>> response = new ArrayList<>();
        for (Event event : events) {
            Integer available = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM public.seats WHERE event_id = ? AND status = 'AVAILABLE'",
                    Integer.class, event.getId());
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", event.getId());
            item.put("name", event.getName());
            item.put("venue", event.getVenue());
            item.put("eventDate", event.getEventDate());
            item.put("category", event.getCategory());
            item.put("totalSeats", event.getTotalSeats());
            item.put("seatsLeft", available == null ? 0 : available);
            response.add(item);
        }
        return response;
    }

    @GetMapping("/events/{eventId}")
    public ResponseEntity<Map<String, Object>> getEventWithSeats(@PathVariable Long eventId) {
        return eventRepository.findById(eventId)
                .map(event -> {
                    List<Map<String, Object>> seats = jdbcTemplate.queryForList(
                            "SELECT id, seat_number, price, status, current_booking_id, last_fencing_token, version " +
                                    "FROM public.seats WHERE event_id = ? ORDER BY id ASC",
                            eventId
                    );
                    Map<String, Object> body = new LinkedHashMap<>();
                    body.put("event", event);
                    body.put("seats", seats);
                    return ResponseEntity.ok(body);
                })
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/events")
    public ResponseEntity<Map<String, Object>> createEvent(@RequestBody CreateEventRequest req) {
        Event event = new Event();
        event.setName(req.name());
        event.setVenue(req.venue());
        event.setCategory(req.category() == null || req.category().isBlank() ? "CONCERT" : req.category());
        event.setEventDate(req.eventDate() != null ? req.eventDate() : Instant.now().plusSeconds(86400L * 30));
        int seatCount = Math.min(Math.max(req.seatCount(), 1), 500);
        event.setTotalSeats(seatCount);
        Event saved = eventRepository.save(event);

        BigDecimal price = req.price() != null ? req.price() : new BigDecimal("150.00");
        List<Seat> seats = new ArrayList<>();
        for (int i = 1; i <= seatCount; i++) {
            Seat s = new Seat();
            s.setEventId(saved.getId());
            s.setSeatNumber("S-" + i);
            s.setEventName(saved.getName());
            s.setPrice(price);
            s.setStatus("AVAILABLE");
            s.setReserved(false);
            s.setLastFencingToken(0L);
            seats.add(s);
        }
        seatRepository.saveAll(seats);
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "event", saved,
                "seatsCreated", seats.size()
        ));
    }

    @PostMapping("/bookings/hold/{seatId}")
    public ResponseEntity<?> holdSeat(
            @PathVariable Long seatId,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = "X-Trace-Id", required = false) String traceId,
            @RequestBody HoldRequest req) {
        long startNs = System.nanoTime();
        HoldConfirmService.HoldResult result =
                holdConfirmService.holdSeat(seatId, req.userEmail(), idempotencyKey, req.ttlSeconds(), traceId);
        long latencyMs = (System.nanoTime() - startNs) / 1_000_000L;

        HttpStatus status = switch (result.outcome()) {
            case HELD -> HttpStatus.CREATED;
            case REPLAYED -> HttpStatus.OK;
            case CONFLICT -> HttpStatus.CONFLICT;
            case BUSY -> HttpStatus.SERVICE_UNAVAILABLE;
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
        };

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("outcome", result.outcome().name());
        body.put("message", result.message());
        body.put("fencingToken", result.fencingToken());
        body.put("latencyMs", latencyMs);
        body.put("booking", result.booking());
        return ResponseEntity.status(status).body(body);
    }

    @PostMapping("/bookings/{bookingId}/confirm")
    public ResponseEntity<?> confirmBooking(
            @PathVariable Long bookingId,
            @RequestHeader(value = "X-Trace-Id", required = false) String traceId,
            @RequestBody ConfirmRequest req) {
        HoldConfirmService.ConfirmResult result =
                holdConfirmService.confirmBooking(bookingId, req.paymentTxRef(), traceId);
        HttpStatus status = switch (result.outcome()) {
            case CONFIRMED, ALREADY_CONFIRMED_SAME_PAYMENT -> HttpStatus.OK;
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
            default -> HttpStatus.CONFLICT;
        };
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("outcome", result.outcome().name());
        body.put("message", result.message());
        body.put("refundStatus", result.refundStatus());
        body.put("booking", result.booking());
        return ResponseEntity.status(status).body(body);
    }

    @PostMapping("/bookings/{bookingId}/cancel")
    public ResponseEntity<Map<String, Object>> cancelBooking(
            @PathVariable Long bookingId,
            @RequestHeader(value = "X-Trace-Id", required = false) String traceId) {
        boolean cancelled = holdConfirmService.cancelBooking(bookingId, traceId);
        return cancelled
                ? ResponseEntity.ok(Map.of("cancelled", true, "bookingId", bookingId))
                : ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("cancelled", false, "bookingId", bookingId));
    }

    @GetMapping("/bookings")
    public List<Booking> listBookings(@RequestParam(required = false) String userEmail) {
        return (userEmail != null && !userEmail.isBlank())
                ? bookingRepository.findByUserEmailOrderByCreatedAtDesc(userEmail.trim().toLowerCase(Locale.ROOT))
                : bookingRepository.findAll();
    }

    @GetMapping("/bookings/{bookingId}/trace")
    public ResponseEntity<Map<String, Object>> pipelineTrace(@PathVariable Long bookingId) {
        return bookingRepository.findById(bookingId)
                .map(booking -> {
                    List<Map<String, Object>> outboxRows = jdbcTemplate.queryForList(
                            "SELECT id, status, attempts, created_at, published_at, last_error " +
                                    "FROM public.outbox_events WHERE aggregate_id = ? ORDER BY created_at ASC",
                            String.valueOf(booking.getSeatId())
                    );
                    Map<String, Object> trace = new LinkedHashMap<>();
                    trace.put("booking", booking);
                    trace.put("outboxEvents", outboxRows);
                    return ResponseEntity.ok(trace);
                })
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/demo/outbox")
    public ResponseEntity<Map<String, Object>> outboxSummary() {
        long pending = outboxRepository.countByStatus(OutboxEvent.OutboxStatus.PENDING);
        long published = outboxRepository.countByStatus(OutboxEvent.OutboxStatus.PUBLISHED);
        long failed = outboxRepository.countByStatus(OutboxEvent.OutboxStatus.FAILED);
        return ResponseEntity.ok(Map.of(
                "paused", outboxPublisher.isPaused(),
                "pending", pending,
                "published", published,
                "failed", failed,
                "recent", outboxRepository.findTop50ByOrderByCreatedAtDesc()
        ));
    }

    @GetMapping("/demo/toggles")
    public Map<String, Object> getToggles() {
        return Map.of(
                "demoMode", demoMode,
                "redisLockEnabled", holdConfirmService.isRedisLockEnabled(),
                "preLockCheckEnabled", holdConfirmService.isPreLockCheckEnabled(),
                "expiryJobEnabled", holdConfirmService.isExpiryJobEnabled(),
                "outboxPaused", outboxPublisher.isPaused()
        );
    }

    @PostMapping("/demo/toggles")
    public ResponseEntity<?> updateToggles(
            @RequestParam(required = false) Boolean redisLockEnabled,
            @RequestParam(required = false) Boolean preLockCheckEnabled,
            @RequestParam(required = false) Boolean expiryJobEnabled,
            @RequestParam(required = false) Boolean outboxPaused) {
        if (!demoMode) return demoDisabled();
        if (redisLockEnabled != null) holdConfirmService.setRedisLockEnabled(redisLockEnabled);
        if (preLockCheckEnabled != null) holdConfirmService.setPreLockCheckEnabled(preLockCheckEnabled);
        if (expiryJobEnabled != null) holdConfirmService.setExpiryJobEnabled(expiryJobEnabled);
        if (outboxPaused != null) outboxPublisher.setPaused(outboxPaused);
        return ResponseEntity.ok(getToggles());
    }

    @PostMapping("/demo/unguarded/reset/{seatId}")
    public ResponseEntity<?> resetUnguarded(@PathVariable Long seatId) {
        if (!demoMode) return demoDisabled();
        raceLabDemoService.resetDemoSeat(seatId);
        return ResponseEntity.ok(raceLabDemoService.inspectDemoSeat(seatId));
    }

    @PostMapping("/demo/unguarded/book/{seatId}")
    public ResponseEntity<?> bookUnguarded(
            @PathVariable Long seatId,
            @RequestParam(defaultValue = "demo@example.com") String userEmail) {
        if (!demoMode) return demoDisabled();
        boolean created = raceLabDemoService.bookNoGuards(seatId, userEmail);
        return ResponseEntity.status(created ? HttpStatus.CREATED : HttpStatus.CONFLICT)
                .body(Map.of("schema", "demo_unguarded", "created", created, "seatId", seatId));
    }

    @PostMapping("/demo/unguarded/fencing-write/{seatId}")
    public ResponseEntity<?> fencingWrite(
            @PathVariable Long seatId,
            @RequestParam long token,
            @RequestParam(defaultValue = "demo@example.com") String userEmail) {
        if (!demoMode) return demoDisabled();
        int updated = raceLabDemoService.writeWithFencingOnly(seatId, token, userEmail);
        return ResponseEntity.status(updated == 1 ? HttpStatus.CREATED : HttpStatus.CONFLICT)
                .body(Map.of("schema", "demo_unguarded", "updatedRows", updated, "token", token));
    }

    @GetMapping("/demo/unguarded/inspect/{seatId}")
    public ResponseEntity<?> inspectUnguarded(@PathVariable Long seatId) {
        return ResponseEntity.ok(raceLabDemoService.inspectDemoSeat(seatId));
    }

    @GetMapping("/demo/drift-incidents")
    public Map<String, Object> listDriftIncidents() {
        return Map.of("incidents", driftRepository.findTop50ByOrderByIdDesc());
    }

    @PostMapping("/demo/expire-now")
    public Map<String, Object> expireNow() {
        return Map.of("expiredCount", holdConfirmService.expireDueHolds());
    }

    @PostMapping("/demo/reset")
    public ResponseEntity<?> resetAll() {
        if (!demoMode) return demoDisabled();
        jdbcTemplate.execute("DELETE FROM public.drift_incidents");
        jdbcTemplate.execute("DELETE FROM public.bookings");
        jdbcTemplate.execute("DELETE FROM public.outbox_events");
        jdbcTemplate.execute("DELETE FROM demo_unguarded.bookings");
        jdbcTemplate.execute("UPDATE public.seats SET status = 'AVAILABLE', is_reserved = FALSE, current_booking_id = NULL, last_fencing_token = 0, version = 0");
        jdbcTemplate.execute("UPDATE demo_unguarded.seats SET status = 'AVAILABLE', current_booking_id = NULL, last_fencing_token = 0, version = 0");
        holdConfirmService.setRedisLockEnabled(true);
        holdConfirmService.setPreLockCheckEnabled(true);
        holdConfirmService.setExpiryJobEnabled(true);
        outboxPublisher.setPaused(false);
        return ResponseEntity.ok(Map.of("reset", true));
    }

    private ResponseEntity<Map<String, String>> demoDisabled() {
        return ResponseEntity.status(HttpStatus.FORBIDDEN)
                .body(Map.of("code", "DEMO_MODE_DISABLED", "error", "Enable DEMO_MODE=true to access demo controls."));
    }

    public record CreateEventRequest(String name, String venue, String category, Instant eventDate, int seatCount, BigDecimal price) {}
    public record HoldRequest(String userEmail, Integer ttlSeconds) {}
    public record ConfirmRequest(String paymentTxRef) {}
}
