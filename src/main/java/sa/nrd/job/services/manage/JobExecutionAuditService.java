package sa.nrd.job.services.manage;

import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.entities.manage.JobDetails;
import sa.nrd.job.entities.manage.JobExecutionAudit;
import sa.nrd.job.entities.manage.JobServerDetails;

import java.util.List;


public interface JobExecutionAuditService {
    JobExecutionAudit saveAudit(JobDetails job, JobServerDetails server, Long ninRangeStart, Long ninRangeEnd, String status);
    void updateStatus(Long auditId, ExecutionStatus status );
    List<JobServerDetails> filterOutProcessingServers(List<JobServerDetails> servers);
}
