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
import sa.nrd.job.services.manage.JobExecutionAuditService;
import sa.nrd.job.services.manage.JobExecutionService;

import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

@Service
public class JobExecutorService4 {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;

    //fields are in-memory temporary storage-> not stored in the database
    //This stores the execution records waiting to be sent to each server.
    //pendingExecutionsByServer is filled when audits/executions are created
    private final Map<String, Queue<JobExecutionEntity>> pendingExecutionsByServer = new ConcurrentHashMap<>();
    //stores which server names are currently processing an execution.
    //activeServers is filled when an execution is sent to a server.
    private final Set<String> activeServers = ConcurrentHashMap.newKeySet();

    public JobExecutorService4(JobExecutionAuditService auditService,
                               BeneficiaryService beneficiaryService,
                               JobExecutionService executionService) {
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
    }

    /**
     * Creates audit/execution records and sends one execution per server.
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

        jobs.sort(Comparator.comparingInt(job -> job.getPriority() == null ? Integer.MAX_VALUE : job.getPriority()));

        int totalBeneficiaries = beneficiaryService.getCount();

        if (totalBeneficiaries <= 0) {
            logger.warn("No beneficiaries found to process");
            return;
        }

        int chunkSize = (int) Math.ceil((double) totalBeneficiaries / servers.size());

        logger.info("Total beneficiaries = {}, chunk per server = {}", totalBeneficiaries, chunkSize);

        for (int i = 0; i < servers.size(); i++) {
            JobServerDetails server = servers.get(i);

            int start = i * chunkSize;

            if (start >= totalBeneficiaries) {
                break;
            }

            int end = Math.min(start + chunkSize, totalBeneficiaries);

            //prepares execution records per server-> audit record & execution record
            //Then it stores the execution in a temporary queue: each server has its own queue
            prepareExecutionsForServer(jobs, server, start, end);
        }

        //after we finish the all queues for all servers (pendingExecutionsByServer) we send each execution to related server
        //sends one execution to each server
        dispatchNextForAllServers();
    }

    /**
     * Creates audit/execution records and stores them in the server queue.
     *
     * @param jobs jobs to execute
     * @param server executor server
     * @param start beneficiary range start
     * @param end beneficiary range end
     */
    private void prepareExecutionsForServer(List<JobDetails> jobs,
                                            JobServerDetails server,
                                            int start,
                                            int end) {

        //creates or gets "the queue" for a specific server
        //pendingExecutionsByServer: SRV_01_01 -> [executionId 1, executionId 5, executionId 9]
        Queue<JobExecutionEntity> serverQueue = pendingExecutionsByServer
                .computeIfAbsent(server.getServerName(), key -> new ConcurrentLinkedQueue<>());

        for (JobDetails job : jobs) {
            JobExecutionAudit audit = createAudit(job, server, start, end);
            JobExecutionEntity execution = createExecution(job, server, start, end, audit);

            //stores the execution in that server’s queue
            serverQueue.add(execution);

            logger.info("Prepared executionId={} for server={}, jobName={}, range={} - {}",
                    execution.getExecutionId(),
                    server.getServerName(),
                    job.getJobName(),
                    start,
                    end);
        }
    }

    /**
     * Creates one audit record.
     *
     * @param job job details
     * @param server executor server
     * @param start beneficiary range start
     * @param end beneficiary range end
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
     * Creates one execution record.
     *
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
     * Sends one execution to each server if the server is not already active.
     */
    private void dispatchNextForAllServers() {
        //loops over all server queues
        for (String serverName : pendingExecutionsByServer.keySet()) {
            dispatchNextForServer(serverName);
        }
    }

    /**
     * Sends the next execution for one server if the server is free.
     *
     * @param serverName server name
     */
    private void dispatchNextForServer(String serverName) {
        //It prevents sending two executions to the same server at the same time
        //If this server already has one running execution, do not send another execution to it now.
        //true  -> if serverName was not already inside the set
        //false -> if serverName already exists inside the set
        if (!activeServers.add(serverName)) {
            logger.info("Server {} already has active execution", serverName);
            return;
        }

        //Then it gets the queue for that server that holds executions
        Queue<JobExecutionEntity> queue = pendingExecutionsByServer.get(serverName);

        //If the queue is empty, it removes the server from active list
        if (queue == null || queue.isEmpty()) {
            activeServers.remove(serverName);
            logger.info("No pending executions for server {}", serverName);
            return;
        }

        //if queue not empty -> get one execution
        JobExecutionEntity execution = queue.poll();

        if (execution == null) {
            activeServers.remove(serverName);
            return;
        }

        /**
         * CompletableFuture.runAsync(() -> callExecutorByExecutionId(execution)) ->
         * This means the Manager does not block all servers.
         * Each server call runs separately.
         * So server 1, 2, 3, and 4 can work at the same time.
         *
         *  .whenComplete ->
         * When this server finishes current execution,
         * mark it as free,
         * then send the next pending execution for the same server.
         */
        CompletableFuture.runAsync(() -> callExecutorByExecutionId(execution))
                .whenComplete((result, exception) -> {
                    //If the server is already working, do not send another execution to it.
                    //after server is finished -> remove server from  active list to send execution and rerun
                    //this line is what keeps the queue moving
                    activeServers.remove(serverName);

                    if (exception != null) {
                        logger.error("ExecutionId={} finished with error on server={}",
                                execution.getExecutionId(),
                                serverName,
                                exception);
                    }
                   // Sends the next execution for one server if the server is free “send next after finish"
                    dispatchNextForServer(serverName);
                });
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

            // NOT set SUCCESS here
            // SUCCESS must come from the EXECUTOR MODULE after job finishes.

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