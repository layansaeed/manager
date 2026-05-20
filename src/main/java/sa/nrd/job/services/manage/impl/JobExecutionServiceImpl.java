package sa.nrd.job.services.manage.impl;

import jakarta.transaction.Transactional;
import org.springframework.stereotype.Service;
import sa.nrd.job.entities.manage.JobExecutionAudit;
import sa.nrd.job.entities.manage.JobExecutionEntity;
import sa.nrd.job.entities.manage.JobServerDetails;
import sa.nrd.job.repository.JobExecutionAuditRepository;
import sa.nrd.job.repository.JobExecutionRepository;
import sa.nrd.job.services.manage.JobExecutionService;

import java.util.List;

@Service
public class JobExecutionServiceImpl implements JobExecutionService {

    private final JobExecutionRepository repository;
    private final JobExecutionAuditRepository auditRepository;

    public JobExecutionServiceImpl(JobExecutionRepository repository,
                                   JobExecutionAuditRepository auditRepository) {
        this.repository = repository;
        this.auditRepository = auditRepository;
    }

    @Override
    public JobExecutionEntity createExecution(JobExecutionEntity execution) {
        return repository.save(execution);
    }

    @Override
    public JobExecutionEntity getById(Long executionId) {
        return repository.findById(executionId)
                .orElseThrow(() -> new IllegalArgumentException("Execution not found for id: " + executionId));
    }

    @Override
    public List<JobExecutionEntity> getByJobName(String jobName) {
        return repository.findByJob_JobName(jobName);
    }

    @Override
    public void deleteById(Long executionId) {
        repository.deleteById(executionId);
    }

    @Override
    @Transactional
    public JobExecutionEntity assignServer(Long executionId, JobServerDetails server) {
        JobExecutionEntity execution = repository.findById(executionId)
                .orElseThrow(() -> new IllegalArgumentException("Execution not found for id: " + executionId));

        JobExecutionAudit audit = execution.getAudit();

        if (audit == null) {
            throw new IllegalArgumentException("Audit not found for execution id: " + executionId);
        }

        execution.setServer(server);
        audit.setServer(server);

        auditRepository.save(audit);
        return repository.save(execution);
    }
}