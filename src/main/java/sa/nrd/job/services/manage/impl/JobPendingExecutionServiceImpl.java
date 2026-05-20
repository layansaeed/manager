package sa.nrd.job.services.manage.impl;

import jakarta.transaction.Transactional;
import org.springframework.stereotype.Service;
import sa.nrd.job.entities.manage.JobExecutionEntity;
import sa.nrd.job.entities.manage.JobPendingExecution;
import sa.nrd.job.repository.JobExecutionRepository;
import sa.nrd.job.repository.JobPendingExecutionRepository;
import sa.nrd.job.services.manage.JobPendingExecutionService;

@Service
public class JobPendingExecutionServiceImpl implements JobPendingExecutionService {

    private final JobPendingExecutionRepository repository;
    private final JobExecutionRepository executionRepository;


    public JobPendingExecutionServiceImpl(JobPendingExecutionRepository repository,
                                          JobExecutionRepository executionRepository) {
        this.repository = repository;
        this.executionRepository = executionRepository;
    }

    @Override
    @Transactional
    public void add(Long executionId) {
        if (repository.existsByExecution_ExecutionId(executionId)) {
            return;
        }

        JobExecutionEntity execution = executionRepository.findById(executionId)
                .orElseThrow(() -> new IllegalArgumentException("Execution not found for id: " + executionId));

        repository.save(new JobPendingExecution(execution));
    }

    /**
     * Takes the first pending execution id from DB and removes it.
     *
     * synchronized is simple protection for multiple callback threads inside one Manager instance.
     */
    @Override
    @Transactional
    public synchronized Long poll() {
        return repository.findFirstByOrderByPendingIdAsc()
                .map(pendingExecution -> {
                    Long executionId = pendingExecution.getExecutionId();
                    repository.delete(pendingExecution);
                    return executionId;
                })
                .orElse(null);
    }

    @Override
    public boolean hasPending() {
        return repository.count() > 0;
    }

    @Override
    public long count() {
        return repository.count();
    }
}