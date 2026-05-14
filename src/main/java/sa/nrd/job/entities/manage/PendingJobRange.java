package sa.nrd.job.entities.manage;

/**
 * This job and this range need to be processed.
 * But we have not assigned it to a server yet.
 *
 * It does not contain:
 * executionId
 * server
 * auditId
 * Those are created later, when a server actually takes the job.
 * @param job
 * @param start
 * @param end
 */
public record PendingJobRange(JobDetails job, int start, int end) {

}
