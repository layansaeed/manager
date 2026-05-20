package sa.nrd.job.services;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.entities.manage.JobDetails;
import sa.nrd.job.entities.manage.JobExecutionAudit;
import sa.nrd.job.entities.manage.JobExecutionEntity;
import sa.nrd.job.entities.manage.JobServerDetails;
import sa.nrd.job.entities.manage.PendingJobRange;
import sa.nrd.job.services.manage.JobExecutionAuditService;
import sa.nrd.job.services.manage.JobExecutionService;

import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;

@Service
public class JobExecutorService1 {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;

    /**
     * Stores pending job ranges until an available executor server takes them.
     * Each item represents one job and one beneficiary range.
     * ex:
     * HRSD 0 - 2500
     * HRSD 2500 - 5000
     * .
     * .
     */
    private final Queue<PendingJobRange> pendingJobRanges = new ConcurrentLinkedQueue<>();

    public JobExecutorService1(JobExecutionAuditService auditService,
                               BeneficiaryService beneficiaryService,
                               JobExecutionService executionService) {
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
    }

    /**
     * Creates pending job ranges and starts dispatching them to available executor servers.
     *
     * @param jobs jobs that should be executed
     * @param servers executor servers that can receive executions
     */
    public void dispatchJobsToServers(List<JobDetails> jobs, List<JobServerDetails> servers) {
        if (jobs == null || jobs.isEmpty()) {
            logger.warn("No jobs available at {}", Instant.now());
            return;
        }

        if (servers == null || servers.isEmpty()) {
            logger.warn("No servers available at {}", Instant.now());
            return;
        }

//        if (isAnotherDispatchRunning(servers)) {
//            return;
//        }

        //add null priority at end
        jobs.sort(Comparator.comparingInt(job ->
                job.getPriority() == null ? Integer.MAX_VALUE : job.getPriority()
        ));

        int totalBeneficiaries = beneficiaryService.getCount();

        if (totalBeneficiaries <= 0) {
            logger.warn("No beneficiaries found to process");
            return;
        }

        int chunkSize = (int) Math.ceil((double) totalBeneficiaries / servers.size());

        logger.info("Total beneficiaries={}, chunk per server={}", totalBeneficiaries, chunkSize);

        preparePendingJobs(jobs, servers, totalBeneficiaries, chunkSize);
        dispatchNextForAllServers(servers);
    }

    /**
     * Checks whether a dispatch is already running.
     * Pending ranges mean there is still work waiting in memory.
     * Busy servers mean executions are still running according to the audit status.
     *
     * @param servers executor servers to check
     * @return true if another dispatch is still running
     */
//    private boolean isAnotherDispatchRunning(List<JobServerDetails> servers) {
//        List<JobServerDetails> freeServers = auditService.filterOutProcessingServers(servers);
//        int busyServersCount = servers.size() - freeServers.size();
//
//        if (!pendingJobRanges.isEmpty() || busyServersCount > 0) {
//            logger.warn("Another dispatch is already running. Pending jobs={}, busy servers={}",
//                    pendingJobRanges.size(),
//                    busyServersCount);
//            return true;
//        }
//
//        return false;
//    }

    /**
     * Prepares pending job ranges in memory.
     *range chunk= Beneficiaries are split by server count, then every job is added for each range.
     *
     * @param jobs jobs that should be executed
     * @param servers executor servers used to calculate ranges
     * @param totalBeneficiaries total number of beneficiaries
     * @param chunkSize number of beneficiaries per range
     */
    private void preparePendingJobs(List<JobDetails> jobs,
                                    List<JobServerDetails> servers,
                                    int totalBeneficiaries,
                                    int chunkSize) {

        for (int i = 0; i < servers.size(); i++) {
            int start = i * chunkSize;

            if (start >= totalBeneficiaries) {
                break;
            }

            int end = Math.min(start + chunkSize, totalBeneficiaries);

            for (JobDetails job : jobs) {
                pendingJobRanges.add(new PendingJobRange(job, start, end));

                logger.info("Prepared pending jobName={}, range={} - {}",
                        job.getJobName(),
                        start,
                        end);
            }
        }

        logger.info("Total pending jobs prepared={}", pendingJobRanges.size());
    }

    /**
     * Starts dispatching work to all provided servers.
     * Each server tries to take one pending job range from the shared queue.
     *
     * @param servers executor servers that can receive executions
     */
    private void dispatchNextForAllServers(List<JobServerDetails> servers) {
        for (JobServerDetails server : servers) {
            dispatchNextForServer(server);
        }
    }

    /**
     * Sends the next pending job range to the given server if the server is free.
     * The manager creates the audit and execution records before submitting the execution id.
     * If the HTTP submission fails, the audit is marked as failed and the same server tries the next pending job.
     *
     * @param server executor server that should receive the next execution
     */
    private void dispatchNextForServer(JobServerDetails server) {
        String serverName = server.getServerName();

        //sync at one server level
        List<JobServerDetails> freeServers = auditService.filterOutProcessingServers(List.of(server));

        if (freeServers.isEmpty()) {
            logger.info("Server {} is busy based on audit status", serverName);
            return;
        }

        PendingJobRange pendingJobRange = pendingJobRanges.poll();

        if (pendingJobRange == null) {
            logger.info("No pending jobs found for server={}", serverName);
            return;
        }

        JobExecutionAudit audit = createAudit(pendingJobRange, server);
        JobExecutionEntity execution = createExecution(pendingJobRange, server, audit);

        CompletableFuture.runAsync(() -> sendExecutionIdToExecutor(execution))
                // HTTP submission fails
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                        logger.error("Failed to submit executionId={} to server={}",
                                execution.getExecutionId(),
                                serverName,
                                exception);

                        dispatchNextForServer(server);
                    }
                });
    }

    /**
     * Creates an audit record for the selected job range and server.
     *
     * @param pendingJobRange selected pending job range
     * @param server selected executor server
     * @return saved audit record
     */
    private JobExecutionAudit createAudit(PendingJobRange pendingJobRange,
                                          JobServerDetails server) {
        return auditService.saveAudit(
                pendingJobRange.job(),
                server,
                (long) pendingJobRange.start(),
                (long) pendingJobRange.end(),
                ExecutionStatus.PREPARING.name()
        );
    }

    /**
     * Creates an execution record linked to the selected audit record.
     *
     * @param pendingJobRange selected pending job range
     * @param server selected executor server
     * @param audit related audit record
     * @return saved execution entity
     */
    private JobExecutionEntity createExecution(PendingJobRange pendingJobRange,
                                               JobServerDetails server,
                                               JobExecutionAudit audit) {
        JobExecutionEntity execution = new JobExecutionEntity(
                pendingJobRange.job(),
                server,
                (long) pendingJobRange.start(),
                (long) pendingJobRange.end(),
                audit
        );

        return executionService.createExecution(execution);
    }

    /**
     * Sends the execution id to the executor project.
     * This call only submits the execution id; it does not mean the job finished.
     * The executor releases the server by calling the manager callback after real processing is finished.
     * If submission fails, the audit is marked as failed and the exception is rethrown to the CompletableFuture.
     *
     * @param execution execution entity that should be submitted
     */
    private void sendExecutionIdToExecutor(JobExecutionEntity execution) {
        JobServerDetails server = execution.getServer();
        JobExecutionAudit audit = execution.getAudit();
        Long executionId = execution.getExecutionId();

        URI uri = buildJobExecutorUri(server, executionId);

        logger.info("Submitting executionId={} to Executor URL={}", executionId, uri);

        try {
            restTemplate.postForEntity(uri, null, Void.class);

            logger.info("ExecutionId={} submitted to server={}. Waiting for Executor callback.",
                    executionId,
                    server.getServerName());
        } catch (Exception ex) {
            logger.error("Error submitting executionId={} to server={}: {}",
                    executionId,
                    server.getServerName(),
                    ex.getMessage(),
                    ex);

            if (audit != null && audit.getAuditId() != null) {
                auditService.updateStatus(audit.getAuditId(), ExecutionStatus.FAILED);
            }

            throw ex;
        }
    }

    /**
     * Handles the callback received from the executor when real processing is finished.
     * After the server finishes its current execution, the manager tries to dispatch the next pending job to it.
     *
     * @param executionId finished execution id
     */
    public void handleExecutionFinished(Long executionId) {
        JobExecutionEntity execution = executionService.getById(executionId);
        JobExecutionAudit audit = execution.getAudit();

        if (audit == null) {
            logger.warn("Finished callback received for executionId={}, but no audit was found", executionId);
            return;
        }

        JobServerDetails server = audit.getServer();

        if (server == null) {
            logger.warn("Finished callback received for executionId={}, but no server was found from auditId={}",
                    executionId,
                    audit.getAuditId());
            return;
        }

        logger.info("ExecutionId={} finished on server={}. Dispatching next pending job if exists.",
                executionId,
                server.getServerName());

        dispatchNextForServer(server);
    }

    /**
     * Builds the executor API URI for the given execution id.
     *
     * @param server executor server details
     * @param executionId execution id to submit
     * @return executor endpoint URI
     */
    private URI buildJobExecutorUri(JobServerDetails server, Long executionId) {
        return UriComponentsBuilder.newInstance()
                .scheme("http")
                .host(server.getIpAddress())
                .port(server.getPortNumber())
                .path("/v1/job-executor/{executionId}")
                .buildAndExpand(executionId)
                .toUri();
    }
}