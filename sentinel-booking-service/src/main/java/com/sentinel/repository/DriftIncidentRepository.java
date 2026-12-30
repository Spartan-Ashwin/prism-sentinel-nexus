package com.sentinel.repository;

import com.sentinel.model.DriftIncident;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface DriftIncidentRepository extends JpaRepository<DriftIncident, Long> {
    Optional<DriftIncident> findByBookingIdAndPaymentTxRefAndIncidentType(
            Long bookingId, String paymentTxRef, String incidentType);

    List<DriftIncident> findTop50ByOrderByIdDesc();
}
