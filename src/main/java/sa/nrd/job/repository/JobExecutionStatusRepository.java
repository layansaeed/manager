package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.entities.manage.JobExecutionStatus;

@Repository
public interface JobExecutionStatusRepository extends JpaRepository<JobExecutionStatus, ExecutionStatus> {
    JobExecutionStatus findByStatus(ExecutionStatus status);
}
