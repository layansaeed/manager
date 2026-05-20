package sa.nrd.job.services;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.constants.JobInstanceMode;
import sa.nrd.job.entities.manage.*;
import sa.nrd.job.services.manage.JobExecutionAuditService;
import sa.nrd.job.services.manage.JobExecutionService;
import sa.nrd.job.services.manage.JobPendingExecutionService;
import sa.nrd.job.services.manage.JobServerDetailsService;

import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;

@Service
public class JobExecutorService {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobServerDetailsService serverService;
    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;

    /**
     * Stores and polls pending execution ids from DB.
     * This replaces the in-memory queue.
     */
    private final JobPendingExecutionService pendingExecutionService;

    public JobExecutorService(JobServerDetailsService serverService, JobExecutionAuditService auditService,
                              BeneficiaryService beneficiaryService,
                              JobExecutionService executionService, JobPendingExecutionService pendingExecutionService) {
        this.serverService = serverService;
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
        this.pendingExecutionService = pendingExecutionService;
    }



    /**
     * Creates execution records and starts dispatching them to executor servers.
     *
     * If free servers exist, executions are prepared and submitted immediately.
     * If no free servers exist but there are alive busy servers, one full-range execution
     * is prepared and kept in the queue until a server finishes and calls callback.
     *
     * @param jobs jobs that should be executed
     * @param availableServers free executor servers
     * @param aliveServers alive executor servers, even if currently busy
     */
    public void dispatchJobsToServers(List<JobDetails> jobs,
                                      List<JobServerDetails> availableServers,
                                      List<JobServerDetails> aliveServers) {
        if (jobs == null || jobs.isEmpty()) {
            logger.warn("No jobs available at {}", Instant.now());
            return;
        }

        boolean hasFreeServers = availableServers != null && !availableServers.isEmpty(); //no busy
        boolean hasAliveServers = aliveServers != null && !aliveServers.isEmpty();

        if (!hasFreeServers && !hasAliveServers) {
            logger.warn("No alive servers available at {}", Instant.now());
            return;
        }

        //priority
        jobs.sort(Comparator.comparingInt(job ->
                job.getPriority() == null ? Integer.MAX_VALUE : job.getPriority()
        ));

        int totalBeneficiaries = beneficiaryService.getCount();

        if (totalBeneficiaries <= 0) {
            logger.warn("No beneficiaries found to process");
            return;
        }

        boolean dispatchNow = hasFreeServers;
        preparePendingExecutions(
                jobs,
                availableServers,
                aliveServers,
                totalBeneficiaries,
                hasFreeServers
        );

        if (dispatchNow) {
            dispatchNextForAllServers(availableServers);
        } else {
            logger.info("Execution ids queued for later. Waiting for Executor callback to dispatch.");
        }
    }

    /**
     * Creates audit and execution records, then stores generated execution ids in one global queue.
     * Beneficiaries are split by server count, then every job creates one execution id for each range.
     *
     * @param jobs jobs that should be executed
     * @param servers executor servers used to calculate ranges
     * @param totalBeneficiaries total number of beneficiaries
     * @param chunkSize number of beneficiaries per range
     */
//    private void preparePendingExecutions(List<JobDetails> jobs,
//                                          List<JobServerDetails> servers,
//                                          int totalBeneficiaries,
//                                          int chunkSize) {
//
//
//        for (int i = 0; i < servers.size(); i++) {
//            JobServerDetails initialServer = servers.get(i);
//
//            int start = i * chunkSize;
//
//            if (start >= totalBeneficiaries) {
//                break;
//            }
//
//            int end = Math.min(start + chunkSize, totalBeneficiaries);
//
//            for (JobDetails job : jobs) {
//                JobExecutionAudit audit = createAudit(job, initialServer, start, end);
//                JobExecutionEntity execution = createExecution(job, initialServer, start, end, audit);
//
//                pendingExecutionService.add(execution.getExecutionId());
//
//                logger.info("Prepared executionId={}, jobName={}, initialServer={}, range={} - {}",
//                        execution.getExecutionId(),
//                        job.getJobName(),
//                        initialServer.getServerName(),
//                        start,
//                        end);
//            }
//        }
//
//        logger.info("Total pending execution ids stored in DB={}", pendingExecutionService.count());
//    }

    /**
     * Prepares execution ids based on each job instance mode.
     *
     * MIN means the job runs on one server only.
     * MAX means the job runs on all available servers.
     *
     * If no free server exists but there is an alive busy server,
     * one full-range execution is prepared and kept pending until callback.
     */
    private void preparePendingExecutions(List<JobDetails> jobs,
                                          List<JobServerDetails> availableServers,
                                          List<JobServerDetails> aliveServers,
                                          int totalBeneficiaries,
                                          boolean hasFreeServers) {

        for (JobDetails job : jobs) {
            //range calculation now happens per job based on INSTANCE_MODE.
            //In resolve method we check -> If free servers exist:

            JobInstanceMode instanceMode = getInstanceMode(job);

            List<JobServerDetails> serversForJob =
                    resolveServersForJob(job, availableServers, aliveServers, hasFreeServers);

            int chunkSize = (int) Math.ceil((double) totalBeneficiaries / serversForJob.size());

            logger.info("JobName={} will run using INSTANCE_MODE={} on {} server(s). TotalBeneficiaries={}, ChunkSize={}",
                    job.getJobName(),
                    instanceMode,
                    serversForJob.size(),
                    totalBeneficiaries,
                    chunkSize);

            for (int i = 0; i < serversForJob.size(); i++) {
                JobServerDetails initialServer = serversForJob.get(i);

                int start = i * chunkSize;

                if (start >= totalBeneficiaries) {
                    break;
                }

                int end = Math.min(start + chunkSize, totalBeneficiaries);

                JobExecutionAudit audit = createAudit(job, initialServer, start, end);
                JobExecutionEntity execution = createExecution(job, initialServer, start, end, audit);

                pendingExecutionService.add(execution.getExecutionId());

                logger.info("Prepared executionId={}, jobName={}, instanceMode={}, initialServer={}, range={} - {}",
                        execution.getExecutionId(),
                        job.getJobName(),
                        getInstanceMode(job),
                        initialServer.getServerName(),
                        start,
                        end);
            }
        }

        logger.info("Total pending execution ids stored in DB={}", pendingExecutionService.count());
    }

    /**
     * Decides how many servers should be used for the job.
     *
     * MIN uses one server.
     * MAX uses all available servers.
     *
     * If no free server exists, use one alive busy server only and wait for callback.
     */
    private List<JobServerDetails> resolveServersForJob(JobDetails job,
                                                        List<JobServerDetails> availableServers,
                                                        List<JobServerDetails> aliveServers,
                                                        boolean hasFreeServers) {
//If there are no free servers but there is at least one alive busy server: ServersForJob.size() becomes 1.
//INSTANCE_MODE feature only affects the case when there are free servers
        if (!hasFreeServers) {
            logger.info("No free servers found. JobName={} will be queued as full-range execution using one alive busy server={}",
                    job.getJobName(),
                    aliveServers.get(0).getServerName());

            return List.of(aliveServers.get(0));
        }

        JobInstanceMode instanceMode = getInstanceMode(job);

        if (JobInstanceMode.MIN.equals(instanceMode)) {
            logger.info("JobName={} INSTANCE_MODE=MIN. Using one available server={}",
                    job.getJobName(),
                    availableServers.get(0).getServerName());

            return List.of(availableServers.get(0));
        }

        logger.info("JobName={} INSTANCE_MODE=MAX. Using all available servers. ServerCount={}",
                job.getJobName(),
                availableServers.size());

        return availableServers;
    }

    /**
     * Gets instance mode.
     * Default is MAX if value is null.
     */
    private JobInstanceMode getInstanceMode(JobDetails job) {
        return job.getInstanceMode() == null
                ? JobInstanceMode.MAX
                : job.getInstanceMode();
    }

    /**
     * Starts dispatching execution ids to all provided servers.
     * Each server tries to take one execution id from the global queue.
     *
     * @param servers executor servers that can receive executions
     */
    private void dispatchNextForAllServers(List<JobServerDetails> servers) {
        for (JobServerDetails server : servers) {
            dispatchNextForServer(server);
        }
    }

    /**
     * Sends the next pending execution id to the given server.
     * The execution id is taken from the global queue.
     * Before sending it, Manager updates the execution and audit server in DB.
     *
     * @param server executor server that should receive the next execution
     */
    private void dispatchNextForServer(JobServerDetails server) {
        String serverName = server.getServerName();

        Long executionId = pendingExecutionService.poll();

        if (executionId == null) {
            logger.info("No pending execution ids found for server={}", serverName);
            return;
        }

        JobExecutionEntity execution = executionService.assignServer(executionId, server);

        Long auditId = execution.getAudit().getAuditId();

        ExecutionSubmitRequest request = new ExecutionSubmitRequest(
                executionId,
                auditId,
                server.getServerName(),
                server.getIpAddress(),
                server.getPortNumber()
        );

        logger.info("Assigned executionId={} to server={}", executionId, serverName);


        CompletableFuture.runAsync(() -> sendExecutionIdToExecutor(request))
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                        logger.error("Failed to submit executionId={} to server={}",
                                executionId,
                                serverName,
                                exception);
         //error happens before the HTTP request reaches Executor so also update status here
                        auditService.updateStatus(auditId, ExecutionStatus.FAILED);

                        // IMPORTANT:
                        // Do not keep polling all pending ids if server submission failed.
                        // Otherwise 246, 247, 248 will all be removed and fail.
                        // dispatchNextForServer(server);

                    }
                });
    }

    /**
     * Creates an audit record for the selected job range and initial server.
     *
     * @param job selected job
     * @param server initial executor server
     * @param start range start
     * @param end range end
     * @return saved audit record
     */
    private JobExecutionAudit createAudit(JobDetails job,
                                          JobServerDetails server,
                                          int start,
                                          int end) {
        return auditService.saveAudit(
                job,
                server,
                (long) start,
                (long) end,
                ExecutionStatus.PREPARING.name()
        );
    }

    /**
     * Creates an execution record linked to the selected audit record.
     *
     * @param job selected job
     * @param server initial executor server
     * @param start range start
     * @param end range end
     * @param audit related audit record
     * @return saved execution entity
     */
    private JobExecutionEntity createExecution(JobDetails job,
                                               JobServerDetails server,
                                               int start,
                                               int end,
                                               JobExecutionAudit audit) {
        JobExecutionEntity execution = new JobExecutionEntity(
                job,
                server,
                (long) start,
                (long) end,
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
     * @param request ExecutionSubmitRequest that should be submitted
     */
    private void sendExecutionIdToExecutor(ExecutionSubmitRequest request) {
        URI uri = buildJobExecutorUri(
                request.ipAddress(),
                request.portNumber(),
                request.executionId()
        );

        logger.info("Submitting executionId={} to Executor URL={}",
                request.executionId(),
                uri);

        try {
            restTemplate.postForEntity(uri, null, Void.class);

            logger.info("ExecutionId={} submitted to server={}. Waiting for Executor callback.",
                    request.executionId(),
                    request.serverName());

        }  catch (Exception ex) {
            logger.error("Error submitting executionId={} to server={}: {}",
                    request.executionId(),
                    request.serverName(),
                    ex.getMessage(),
                    ex);

            auditService.updateStatus(request.auditId(), ExecutionStatus.FAILED);

            throw ex;
        }
    }

    /**
     * Handles the callback received from the executor when real processing is finished.
     * After the server finishes its current execution, the manager tries to dispatch the next execution id to it.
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

        logger.info("ExecutionId={} finished on server={}. Dispatching next pending execution id if exists.",
                executionId,
                server.getServerName());

        dispatchNextForServer(server);
    }

    /**
     * Called when an Executor server becomes available after the scheduler already started.
     * It does not recalculate ranges.
     * It only tries to give this server the next pending execution id from the global queue.
     *
     * no call dispatchJobsToServers(...) cus we not recalculate ranges.
     * It only calls:dispatchNextForServer(server)
     * @param serverPort executor server name
     */
    public void handleExecutorAvailable(Integer serverPort) {
        if (serverPort == null) {
            logger.warn("Executor available notification ignored because serverPort is null");
            return;
        }

        if (!pendingExecutionService.hasPending()) {
            logger.info("Executor port={} is available, but no pending execution ids exist", serverPort);
            return;
        }

        JobServerDetails server = serverService.getByPortNumber(serverPort);

        List<JobServerDetails> freeServers =
                auditService.filterOutProcessingServers(List.of(server));

        if (freeServers.isEmpty()) {
            logger.info("Executor port={} server={} notified available, but it is still busy based on audit status",
                    serverPort,
                    server.getServerName());
            return;
        }

        logger.info("Executor port={} server={} became available. Dispatching next pending execution id if exists.",
                serverPort,
                server.getServerName());

        dispatchNextForServer(server);
    }

    /**
     * Builds the executor API URI for the given execution id.
     *
     * @param ipAddress , portNumber, executionId details
     * @param executionId execution id to submit
     * @return executor endpoint URI
     */
    private URI buildJobExecutorUri(String ipAddress, Integer portNumber, Long executionId) {
        return UriComponentsBuilder.newInstance()
                .scheme("http")
                .host(ipAddress)
                .port(portNumber)
                .path("/v1/job-executor/{executionId}")
                .buildAndExpand(executionId)
                .toUri();
    }
}