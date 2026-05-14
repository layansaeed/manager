package sa.nrd.job.services;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.entities.manage.*;
import sa.nrd.job.services.manage.JobExecutionAuditService;
import sa.nrd.job.services.manage.JobExecutionService;

import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

@Service
public class JobExecutorService5 {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;

    private final Queue<PendingJobRange> pendingJobRanges = new ConcurrentLinkedQueue<>();
    private final Set<String> activeServers = ConcurrentHashMap.newKeySet();
    private static final long SERVER_FREE_CHECK_DELAY_MS = 5000;
    private static final int SERVER_FREE_CHECK_MAX_ATTEMPTS = 60;

    public JobExecutorService5(JobExecutionAuditService auditService,
                               BeneficiaryService beneficiaryService,
                               JobExecutionService executionService) {
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
    }

    /**
     * Creates pending jobs and sends one execution to each available server.
     *
     * @param jobs jobs to execute
     * @param servers available executor servers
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

        //store jobs debends on priority
       jobs.sort(Comparator.comparingInt(job -> job.getPriority() == null ? Integer.MAX_VALUE : job.getPriority()));

        // Sort jobs by priority
       // jobs.sort(Comparator.comparingInt(JobDetails::getPriority));

        int totalBeneficiaries = beneficiaryService.getCount();

        if (totalBeneficiaries <= 0) {
            logger.warn("No beneficiaries found to process");
            return;
        }

        //Manager calculates beneficiary ranges
        int chunkSize = (int) Math.ceil((double) totalBeneficiaries / servers.size());

        logger.info("Total beneficiaries = {}, chunk per server = {}", totalBeneficiaries, chunkSize);

        //Manager creates pending jobs in memory only
        //After this method finishes, we have pending work in memory for available servers with ranges
        preparePendingJobs(jobs, servers, totalBeneficiaries, chunkSize);

        //After this method starts, Manager begins sending execution IDs to Executor
        dispatchNextForAllServers(servers);
    }

    /**
     * Prepares pending work without assigning it permanently to a server yet.
     *it gives one pending job to each free server
     * This method prepares the work, but it does not create audit or execution records yet.
     * It only creates temporary memory objects called PendingJob.
     * @param jobs jobs to execute
     * @param servers available executor servers
     * @param totalBeneficiaries total beneficiaries count
     * @param chunkSize chunk size per server range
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
    }

    /**
     * Sends one pending job to each free server.
     *
     * @param servers available executor servers
     */
    private void dispatchNextForAllServers(List<JobServerDetails> servers) {
        for (JobServerDetails server : servers) {
            dispatchNextForServer(server);
        }
    }

    /**
     * Sends the next pending job to a specific server if the server is free.
     *
     * @param server executor server
     */
    private void dispatchNextForServer(JobServerDetails server) {
        String serverName = server.getServerName();

        if (!activeServers.add(serverName)) {
            logger.info("Server {} already has active execution", serverName);
            return;
        }

        PendingJobRange pendingJobRange = pendingJobRanges.poll();

        if (pendingJobRange == null) {
            activeServers.remove(serverName);
            logger.info("No pending jobs found for server={}", serverName);
            return;
        }

        JobExecutionAudit audit = createAudit(pendingJobRange, server);
        JobExecutionEntity execution = createExecution(pendingJobRange, server, audit);

        //call async -> at the same time as the number of active/free servers, not as the number of jobs.
        CompletableFuture.runAsync(() -> {
                    callExecutorByExecutionId(execution);
                    waitUntilServerIsFree(server);
                })
                .whenComplete((result, exception) -> {
                    activeServers.remove(serverName);

                    if (exception != null) {
                        logger.error("ExecutionId={} finished with error on server={}",
                                execution.getExecutionId(),
                                serverName,
                                exception);
                        return;
                    }

                    dispatchNextForServer(server);
                });
    }

    /**
     * Waits until the selected server is no longer busy based on audit status.
     *Attempt 1:
     *     Is server free?
     *     If yes -> return and go to next execution id
     *     If no -> wait 5 seconds
     *
     * Attempt 2:
     *     Is server free?
     *     If yes -> return
     *     If no -> wait 5 seconds
     *
     * ...
     *
     * After 60 attempts:
     *     Throw error
     *
     * method prevents Manager from immediately sending the next execution if the server is still busy.
     * @param server executor server
     */
    private void waitUntilServerIsFree(JobServerDetails server) {
        String serverName = server.getServerName();

        for (int attempt = 1; attempt <= SERVER_FREE_CHECK_MAX_ATTEMPTS; attempt++) {
            if (isServerFree(server)) {
                logger.info("Server {} is free after {} check(s)", serverName, attempt);
                return;
            }

            logger.info("Server {} is still busy. Waiting before next check. Attempt={}",
                    serverName,
                    attempt);

            //wait 5 seconds check again
            sleepBeforeNextServerCheck();
        }

        throw new IllegalStateException("Server did not become free within expected time: " + serverName);
    }

    /**
     * Checks if the server is free using the latest audit status.
     * If the server was not removed by the filter, it is free.
     * @param server executor server
     * @return true if server is free
     */
    private boolean isServerFree(JobServerDetails server) {
        //removes servers whose latest audit status is: PREPARING / PROCESSING
        List<JobServerDetails> freeServers =
                auditService.filterOutProcessingServers(List.of(server));

        //should be not empty (success / failed)
        return !freeServers.isEmpty();
    }

    /**
     * Sleeps before checking server availability again.
     */
    private void sleepBeforeNextServerCheck() {
        try {
            Thread.sleep(SERVER_FREE_CHECK_DELAY_MS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for server availability", exception);
        }
    }
    /**
     * Creates one audit record for the selected server.
     *
     * @param pendingJobRange pending job data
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
     * Creates one execution record for the selected server.
     *
     * @param pendingJobRange pending job data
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
     * Calls executor server with one execution id and waits for response.
     *
     * @param execution execution entity
     */
    private void callExecutorByExecutionId(JobExecutionEntity execution) {
        JobServerDetails server = execution.getServer();
        JobExecutionAudit audit = execution.getAudit();
        Long executionId = execution.getExecutionId();

        URI uri = buildJobExecutorUri(server, executionId);

        logger.info("Calling executor URL: {}", uri);

        try {
            restTemplate.postForEntity(uri, null, Void.class);

            logger.info("Executor finished executionId={} on server={}",
                    executionId,
                    server.getServerName());

        } catch (Exception ex) {
            logger.error("Error calling server {} for executionId={}: {}",
                    server.getServerName(),
                    executionId,
                    ex.getMessage(),
                    ex);

            if (audit != null && audit.getAuditId() != null) {
                auditService.updateStatus(audit.getAuditId(), ExecutionStatus.FAILED);
            }

            throw ex;
        }
    }

    /**
     * Builds Executor URI for one execution id.
     *
     * @param server executor server
     * @param executionId execution identifier
     * @return executor URI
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