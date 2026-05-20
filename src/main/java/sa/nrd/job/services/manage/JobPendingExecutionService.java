package sa.nrd.job.services.manage;

public interface JobPendingExecutionService {

    void add(Long executionId);

    Long poll();

    boolean hasPending();

    long count();
}