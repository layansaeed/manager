package sa.nrd.job.services.manage;

import sa.nrd.job.entities.manage.JobExecutionEntity;

import java.util.List;

public interface JobExecutionService {

    JobExecutionEntity createExecution(JobExecutionEntity execution);

    JobExecutionEntity getById(Long executionId);

    List<JobExecutionEntity> getByJobName(String jobName);

    void deleteById(Long executionId);
}