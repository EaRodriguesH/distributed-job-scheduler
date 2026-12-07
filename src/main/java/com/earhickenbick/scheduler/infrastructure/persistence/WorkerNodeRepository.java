package com.earhickenbick.scheduler.infrastructure.persistence;

import com.earhickenbick.scheduler.domain.model.WorkerNode;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface WorkerNodeRepository extends JpaRepository<WorkerNode, String> {

    List<WorkerNode> findAllByOrderByLastHeartbeatAtDesc();
}
