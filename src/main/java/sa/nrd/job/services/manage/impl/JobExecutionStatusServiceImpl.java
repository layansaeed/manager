package sa.nrd.job.services.manage.impl;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.repository.JobExecutionStatusRepository;
import sa.nrd.job.services.manage.JobExecutionStatusService;
import sa.nrd.job.entities.manage.JobExecutionStatus;

import java.util.List;

@Service
@RequiredArgsConstructor
public class JobExecutionStatusServiceImpl implements JobExecutionStatusService {

    private final JobExecutionStatusRepository repository;

    @Override
    public JobExecutionStatus getByStatus(ExecutionStatus status) {
        return repository.findById(status).orElseThrow(() -> new IllegalArgumentException("Status not found: " + status));
    }

    @Override
    public List<JobExecutionStatus> getAllStatuses() {
        return repository.findAll();
    }

    @Override
    public JobExecutionStatus save(JobExecutionStatus entity) {
        return repository.save(entity);
    }

    @Override
    public void delete(ExecutionStatus status) {
        repository.deleteById(status);
    }
}
