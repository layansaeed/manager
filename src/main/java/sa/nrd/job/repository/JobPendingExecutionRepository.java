package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import sa.nrd.job.entities.manage.JobPendingExecution;

import java.util.Optional;

public interface JobPendingExecutionRepository extends JpaRepository<JobPendingExecution, Long> {

    Optional<JobPendingExecution> findFirstByOrderByPendingIdAsc();

    boolean existsByExecution_ExecutionId(Long executionId);
}