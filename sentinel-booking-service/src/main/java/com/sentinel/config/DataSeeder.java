package com.sentinel.config;

import com.sentinel.model.Event;
import com.sentinel.model.Seat;
import com.sentinel.repository.EventRepository;
import com.sentinel.repository.SeatRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Configuration;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Configuration
@Slf4j
@RequiredArgsConstructor
public class DataSeeder implements CommandLineRunner {

    private final EventRepository eventRepository;
    private final SeatRepository seatRepository;

    @Override
    public void run(String... args) {
        if (eventRepository.count() == 0 && seatRepository.count() == 0) {
            Event concert = saveEvent("Grand Central Concert 2026", "Grand Central Arena", "CONCERT", 40, new BigDecimal("150.00"));
            Event summit = saveEvent("Distributed Systems Summit", "Tech Hall A", "CONFERENCE", 30, new BigDecimal("299.00"));
            Event finals = saveEvent("City Esports Finals", "Nexus Stadium", "SPORTS", 30, new BigDecimal("75.00"));
            log.info("Seeded {} events with seats.", List.of(concert, summit, finals).size());
        }
    }

    private Event saveEvent(String name, String venue, String category, int seatCount, BigDecimal price) {
        Event event = new Event();
        event.setName(name);
        event.setVenue(venue);
        event.setCategory(category);
        event.setEventDate(Instant.now().plusSeconds(86400L * 21));
        event.setTotalSeats(seatCount);
        Event saved = eventRepository.save(event);

        List<Seat> seats = new ArrayList<>(seatCount);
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
        return saved;
    }
}
