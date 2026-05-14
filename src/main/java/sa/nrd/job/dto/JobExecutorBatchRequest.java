package sa.nrd.job.dto;

import java.util.List;

public record JobExecutorBatchRequest(
        List<JobExecutorRequest> jobs
) {}
