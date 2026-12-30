package com.sentinel.model;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;

@Entity
@Table(
        name = "drift_incidents",
        uniqueConstraints = @UniqueConstraint(
                name = "uq_drift_booking_tx_type",
                columnNames = {"booking_id", "payment_tx_ref", "incident_type"}
        )
)
@Getter @Setter
@NoArgsConstructor
@AllArgsConstructor
public class DriftIncident {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "booking_id", nullable = false)
    private Long bookingId;

    @Column(name = "payment_tx_ref", nullable = false, length = 128)
    private String paymentTxRef;

    @Column(name = "incident_type", nullable = false, length = 64)
    private String incidentType;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(columnDefinition = "TEXT")
    private String details;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt = Instant.now();
}
