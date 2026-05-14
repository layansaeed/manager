package sa.nrd.job.services.manage;

import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.entities.manage.JobExecutionStatus;
import java.util.List;

public interface JobExecutionStatusService {

    JobExecutionStatus getByStatus(ExecutionStatus status);

    List<JobExecutionStatus> getAllStatuses();

    JobExecutionStatus save(JobExecutionStatus entity);

    void delete(ExecutionStatus status);
}
