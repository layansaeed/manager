package sa.nrd.job.services.manage;

import sa.nrd.job.entities.manage.JobExecutionEntity;
import sa.nrd.job.entities.manage.JobServerDetails;

import java.util.List;

public interface JobExecutionService {

    JobExecutionEntity createExecution(JobExecutionEntity execution);

    JobExecutionEntity getById(Long executionId);

    List<JobExecutionEntity> getByJobName(String jobName);

    void deleteById(Long executionId);

    JobExecutionEntity assignServer(Long executionId, JobServerDetails server);
}