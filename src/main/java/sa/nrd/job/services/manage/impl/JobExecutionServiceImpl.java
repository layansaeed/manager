package sa.nrd.job.services.manage.impl;

import org.springframework.stereotype.Service;
import sa.nrd.job.entities.manage.JobExecutionEntity;
import sa.nrd.job.repository.JobExecutionRepository;
import sa.nrd.job.services.manage.JobExecutionService;

import java.util.List;

@Service
public class JobExecutionServiceImpl implements JobExecutionService {
    private final JobExecutionRepository repository;

    @Override
    public JobExecutionEntity getById(Long executionId) {
        return repository.findById(executionId)
                .orElseThrow(() -> new IllegalArgumentException("Execution not found for id: " + executionId));
    }

    public JobExecutionServiceImpl(JobExecutionRepository repository) {
        this.repository = repository;
    }

    @Override
    public JobExecutionEntity createExecution(JobExecutionEntity execution) {
        return repository.save(execution);
    }

    @Override
    public List<JobExecutionEntity> getByJobName(String jobName) {
        return repository.findByJob_JobName(jobName);
    }

    @Override
    public void deleteById(Long executionId) {
        repository.deleteById(executionId);
    }

}