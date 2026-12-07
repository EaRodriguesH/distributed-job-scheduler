package com.earhickenbick.scheduler.infrastructure.persistence;

import com.earhickenbick.scheduler.domain.model.DeadLetterJob;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface DeadLetterJobRepository extends JpaRepository<DeadLetterJob, UUID> {

    Page<DeadLetterJob> findAllByOrderByFailedAtDesc(Pageable pageable);

    Optional<DeadLetterJob> findByExecutionId(UUID executionId);
}
