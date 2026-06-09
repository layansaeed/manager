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
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;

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
     * If notBusy servers exist, executions are prepared and submitted immediately.
     * there are alive busy servers -> one full-range execution
     * is prepared and kept in the queue until a server finishes and calls callback.
     *
     * @param jobs jobs that should be executed
     * @param notBusyServers notBusy executor servers
     * @param aliveServers alive executor servers, even if currently busy
     */
    public void dispatchJobsToServers(List<JobDetails> jobs,
                                      List<JobServerDetails> notBusyServers,
                                      List<JobServerDetails> aliveServers) {

        boolean hasJobs = jobs != null && !jobs.isEmpty();
        boolean hasAliveServers = aliveServers != null && !aliveServers.isEmpty();

        if (!hasJobs || !hasAliveServers) {
            logger.warn("Dispatch stopped because no jobs or no alive Executor servers are available. jobsCount={}, aliveServersCount={}",
                    jobs == null ? 0 : jobs.size(),
                    aliveServers == null ? 0 : aliveServers.size());
            return;
        }

        /*
         * notBusyServers means:
         * servers that are alive and not currently running another execution.
         */
        boolean hasNotBusyServers = notBusyServers != null && !notBusyServers.isEmpty();

        // priority
        jobs.sort(Comparator.comparingInt(job ->
                job.getPriority() == null ? Integer.MAX_VALUE : job.getPriority()
        ));

        int totalBeneficiaries = beneficiaryService.getCount();

        if (totalBeneficiaries <= 0) {
            logger.warn("No beneficiaries found to process");
            return;
        }

        if (hasNotBusyServers) {
            /*
             * Not-busy server exists:
             * Create execution -> assign to server -> send directly to Executor.
             * Do not store in pending table.
             */
            createAndSubmitExecution(jobs, notBusyServers, totalBeneficiaries);
        } else {
            /*
             * Alive servers exist, but none are not-busy.
             * This means all alive servers are busy.
             * Create execution and store it in pending DB table for later.
             */
            createPendingExecutions(jobs, aliveServers, totalBeneficiaries);

            logger.info("Execution ids queued for later. Waiting for Executor callback/server available.");
        }

    }

    /**
     * Creates execution ids and dispatches them immediately when notBusy servers exist.
     *
     * MIN means the job runs on one server only.
     * MAX means the job runs on all available servers.
     *
     * In this case, execution ids are not stored in the pending DB table
     * because they are submitted immediately.
     *
     *
     */
    private void createAndSubmitExecution(List<JobDetails> jobs,
                                          List<JobServerDetails> notBusyServers,
                                          int totalBeneficiaries) {

        for (JobDetails job : jobs) {
            JobInstanceMode instanceMode = getInstanceMode(job);

            List<JobServerDetails> serversForJob =
                    resolveServersByInstanceMode(job, notBusyServers);

            int chunkSize = (int) Math.ceil((double) totalBeneficiaries / serversForJob.size());

            logger.info("JobName={} will run immediately using INSTANCE_MODE={} on {} server(s). TotalBeneficiaries={}, ChunkSize={}",
                    job.getJobName(),
                    instanceMode,
                    serversForJob.size(),
                    totalBeneficiaries,
                    chunkSize);

            for (int i = 0; i < serversForJob.size(); i++) {
                JobServerDetails server = serversForJob.get(i);

                int start = i * chunkSize;

                if (start >= totalBeneficiaries) {
                    break;
                }

                int end = Math.min(start + chunkSize, totalBeneficiaries);

                //create execution
                JobExecutionAudit audit = createAudit(job, server, start, end);
                JobExecutionEntity execution = createExecution(job, server, start, end, audit);

                logger.info("Prepared immediate executionId={}, jobName={}, instanceMode={}, server={}, range={} - {}",
                        execution.getExecutionId(),
                        job.getJobName(),
                        instanceMode,
                        server.getServerName(),
                        start,
                        end);
                //assign to server
                submitExecutionToServer(execution, server);
            }
        }
    }

    /**
     * Creates execution ids and stores them in the pending DB table when Busy servers exist.
     *
     * This case does not use INSTANCE_MODE because there is Busy server now.
     * One full-range execution is created and kept pending until callback/server available.
     */
    private void createPendingExecutions(List<JobDetails> jobs,
                                                  List<JobServerDetails> aliveServers,
                                                  int totalBeneficiaries) {

        JobServerDetails referenceServer = aliveServers.get(0);

        for (JobDetails job : jobs) {
            int start = 0;
            int end = totalBeneficiaries;

            JobExecutionAudit audit = createAudit(job, referenceServer, start, end);
            JobExecutionEntity execution = createExecution(job, referenceServer, start, end, audit);

            pendingExecutionService.add(execution.getExecutionId());

            logger.info("Prepared pending executionId={}, jobName={}, referenceServer={}, range={} - {}",
                    execution.getExecutionId(),
                    job.getJobName(),
                    referenceServer.getServerName(),
                    start,
                    end);
        }

        logger.info("Total pending execution ids stored in DB={}", pendingExecutionService.count());
    }

    /**
     * Decides how many available servers should be used for the job.
     *
     * MIN uses one available server.
     * MAX uses all available servers.
     *
     */
    private List<JobServerDetails> resolveServersByInstanceMode(JobDetails job,
                                                                 List<JobServerDetails> availableServers) {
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
     * Submits an execution id to the selected Executor server.
     * Uses simple values before async to avoid lazy JPA issues.
     *
     * 2 usages : dispatchNextPendingExecution after (2 actions from executor) and create execution then send directly to server
     *
     */
    private void submitExecutionToServer(JobExecutionEntity execution,
                                         JobServerDetails server) {
        //send directly to Executor
        Long executionId = execution.getExecutionId();
        Long auditId = execution.getAudit().getAuditId();

        ExecutionSubmitRequest request = new ExecutionSubmitRequest(
                executionId,
                auditId,
                server.getServerName(),
                server.getIpAddress(),
                server.getPortNumber()
        );

        logger.info("Assigned executionId={} to server={}", executionId, server.getServerName());

        CompletableFuture.runAsync(() -> callExecutor(request))
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                        logger.error("Failed to submit executionId={} to server={}",
                                executionId,
                                server.getServerName(),
                                exception);

                        auditService.updateStatus(auditId, ExecutionStatus.FAILED);
                    }
                });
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
//    private void dispatchNextForAllServers(List<JobServerDetails> servers) {
//        for (JobServerDetails server : servers) {
//            dispatchNextPendingExecution(server);
//        }
//    }

    /**
     * Sends the next pending execution id to the given server.
     * This is used only for executions waiting in the pending DB table.
     * 2 usages (executor available-> handleExecutorAvailable(...)/callback ->  handleExecutionFinished(...))
     * @param server executor server that should receive the next execution
     */
    private void dispatchNextPendingExecution(JobServerDetails server) {
        String serverName = server.getServerName();

        Long executionId = pendingExecutionService.poll();

        if (executionId == null) {
            logger.info("No pending execution ids found for server={}", serverName);
            return;
        }

        JobExecutionEntity execution = executionService.assignServer(executionId, server);

        submitExecutionToServer(execution, server);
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
     *
     *
     */
    private void callExecutor(ExecutionSubmitRequest request) {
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

        dispatchNextPendingExecution(server);
    }

    /**
     * Called when an Executor server becomes available after the scheduler already started.
     * It does not recalculate ranges.
     * It only tries to give this server the next pending execution id from the global queue.
     * no call dispatchJobsToServers(...) cus we not recalculate ranges.
     * It only calls:dispatchNextPendingExecution(server)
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

        List<JobServerDetails> notBusyServers =
                auditService.filterOutProcessingServers(List.of(server));

        if (notBusyServers.isEmpty()) {
            logger.info("Executor port={} server={} notified available, but it is still busy based on audit status",
                    serverPort,
                    server.getServerName());
            return;
        }

        logger.info("Executor port={} server={} became available. Dispatching next pending execution id if exists.",
                serverPort,
                server.getServerName());

        dispatchNextPendingExecution(server);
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