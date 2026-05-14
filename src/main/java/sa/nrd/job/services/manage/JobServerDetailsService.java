package sa.nrd.job.services.manage;

import sa.nrd.job.entities.manage.JobServerDetails;

import java.util.List;

public interface JobServerDetailsService {

    // void updateServerStatus(JobServerDetails server, ExecutionStatus status);

    List<JobServerDetails> getReadySources();

    List<JobServerDetails> findByServerNameIn(List<String> serverNames);
}