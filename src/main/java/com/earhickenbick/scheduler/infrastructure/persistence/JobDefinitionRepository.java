package com.earhickenbick.scheduler.infrastructure.persistence;

import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobDefinitionRepository extends JpaRepository<JobDefinition, UUID> {

    Optional<JobDefinition> findByName(String name);

    boolean existsByName(String name);

    List<JobDefinition> findByStatusOrderByCreatedAtDesc(JobStatus status);

    @Query(value = """
            SELECT * FROM job_definitions
            WHERE status = 'ACTIVE'
              AND cron_expression IS NOT NULL
              AND next_run_at IS NOT NULL
              AND next_run_at <= :now
            ORDER BY next_run_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT :limit
            """, nativeQuery = true)
    List<JobDefinition> findDueCronJobsForUpdate(@Param("now") Instant now, @Param("limit") int limit);
}
