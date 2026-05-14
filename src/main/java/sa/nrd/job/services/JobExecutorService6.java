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
import sa.nrd.job.services.manage.JobServerDetailsService;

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
public class JobExecutorService6 {

    private static final int RANGE_CHUNK_SIZE = 1000;

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;
    private final JobServerDetailsService serverService;

    private final Queue<PendingJobRange> pendingJobRanges = new ConcurrentLinkedQueue<>();
    private final Set<String> activeServers = ConcurrentHashMap.newKeySet();

    public JobExecutorService6(JobExecutionAuditService auditService,
                               BeneficiaryService beneficiaryService,
                               JobExecutionService executionService,
                               JobServerDetailsService serverService) {
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
        this.serverService = serverService;
    }

    /**
     * Prepares pending jobs and starts dispatching them to available servers.
     *
     * @param jobs jobs to execute
     * @param servers currently available executor servers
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

        if (!pendingJobRanges.isEmpty() || !activeServers.isEmpty()) {
            logger.warn("Another dispatch is already running. Pending jobs={}, active servers={}",
                    pendingJobRanges.size(),
                    activeServers.size());
            return;
        }

        jobs.sort(Comparator.comparingInt(job ->
                job.getPriority() == null ? Integer.MAX_VALUE : job.getPriority()
        ));

        int totalBeneficiaries = beneficiaryService.getCount();

        if (totalBeneficiaries <= 0) {
            logger.warn("No beneficiaries found to process");
            return;
        }

        logger.info("Total beneficiaries = {}, fixed range chunk = {}",
                totalBeneficiaries,
                RANGE_CHUNK_SIZE);

        preparePendingJobs(jobs, totalBeneficiaries);

        dispatchNextForAvailableServers(servers);
    }

    /**
     * Prepares pending work using fixed ranges.
     * The work is not assigned to a server yet.
     *
     * @param jobs jobs to execute
     * @param totalBeneficiaries total beneficiaries count
     */
    private void preparePendingJobs(List<JobDetails> jobs, int totalBeneficiaries) {
        for (int start = 0; start < totalBeneficiaries; start += RANGE_CHUNK_SIZE) {
            int end = Math.min(start + RANGE_CHUNK_SIZE, totalBeneficiaries);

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
     * Rechecks available servers and sends pending jobs to free servers.
     */
    private void refreshAndDispatchAvailableServers() {
        if (pendingJobRanges.isEmpty()) {
            logger.info("No pending jobs remaining");
            return;
        }

        List<JobServerDetails> readyServers = serverService.getReadySources();

        if (readyServers.isEmpty()) {
            logger.warn("No ready servers found during refresh");
            return;
        }

        List<JobServerDetails> availableServers = auditService.filterOutProcessingServers(readyServers);

        if (availableServers.isEmpty()) {
            logger.warn("No available servers found after filtering busy servers");
            return;
        }

        dispatchNextForAvailableServers(availableServers);
    }

    /**
     * Sends one pending job to each available server.
     *
     * @param servers available executor servers
     */
    private void dispatchNextForAvailableServers(List<JobServerDetails> servers) {
        for (JobServerDetails server : servers) {
            dispatchNextForServer(server);
        }
    }

    /**
     * Sends the next pending job to the given server if the server is free.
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

        CompletableFuture.runAsync(() -> callExecutorByExecutionId(execution))
                .whenComplete((result, exception) -> {
                    activeServers.remove(serverName);

                    if (exception != null) {
                        logger.error("ExecutionId={} finished with error on server={}",
                                execution.getExecutionId(),
                                serverName,
                                exception);
                    }

                    refreshAndDispatchAvailableServers();
                });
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