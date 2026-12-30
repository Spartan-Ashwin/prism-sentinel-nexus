package com.sentinel.repository;

import com.sentinel.model.OutboxEvent;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    @Query("""
            SELECT o FROM OutboxEvent o
            WHERE o.status = :status
              AND (o.nextRetryAt IS NULL OR o.nextRetryAt <= :now)
            ORDER BY o.createdAt ASC
            """)
    List<OutboxEvent> findReadyToPublish(
            @Param("status") OutboxEvent.OutboxStatus status,
            @Param("now") Instant now,
            Pageable pageable
    );

    long countByStatus(OutboxEvent.OutboxStatus status);

    List<OutboxEvent> findTop50ByOrderByCreatedAtDesc();

    @Modifying
    @Transactional
    @Query("DELETE FROM OutboxEvent o WHERE o.status = :status AND o.publishedAt < :cutoff")
    int deleteOldByStatus(@Param("status") OutboxEvent.OutboxStatus status, @Param("cutoff") Instant cutoff);
}
