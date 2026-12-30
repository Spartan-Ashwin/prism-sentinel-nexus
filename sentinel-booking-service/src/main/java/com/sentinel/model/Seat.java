package com.sentinel.model;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;

@Entity
@Table(name = "seats")
@Getter @Setter
@NoArgsConstructor
@AllArgsConstructor
public class Seat {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id")
    private Long eventId;

    @Column(name = "seat_number", nullable = false)
    private String seatNumber;

    @Column(name = "event_name", nullable = false)
    private String eventName;

    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal price;

    @Column(nullable = false, length = 24)
    private String status = "AVAILABLE";

    @Column(name = "is_reserved", nullable = false)
    private boolean isReserved = false;

    @Column(name = "current_booking_id")
    private Long currentBookingId;

    @Column(name = "last_fencing_token", nullable = false)
    private Long lastFencingToken = 0L;

    @Version
    private Long version = 0L;
}
