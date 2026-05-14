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
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

@Service
public class JobExecutorService {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;
//represents one job with one beneficiary range that will later
// be converted to an audit and execution record when a server "free-not direct" and takes it.
    private final Queue<PendingJobRange> pendingJobRanges = new ConcurrentLinkedQueue<>();

    //sync at server level
    //prevent sending two executions to the same server at the same time.
    //cus: two threads could check “server is free” at nearly the same time.
    private final Set<String> activeServers = ConcurrentHashMap.newKeySet();

    /**
     * Keeps which execution is currently running on which server.
     * This is used when Executor calls Manager callback after finishing.
     */
  //  private final Map<Long, JobServerDetails> activeExecutionServers = new ConcurrentHashMap<>();

    /**
     * If one thread updates this variable, other threads will see the latest value immediately
     * Because your code uses async/background threads:
     * CompletableFuture.runAsync(...)
     * and callback API requests may run on different threads,
     * volatile helps make sure all threads see the newest value of: currentDispatchServers
     *
     * Without volatile, this could happen:
     * Thread 1 updates currentDispatchServers
     * Thread 2 reads old value
     *
     * With volatile:
     * Thread 1 updates currentDispatchServers
     * Thread 2 reads latest value
     */

   // private volatile List<JobServerDetails> currentDispatchServers = List.of();

    public JobExecutorService(JobExecutionAuditService auditService,
                              BeneficiaryService beneficiaryService,
                              JobExecutionService executionService) {
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
    }

    /**
     * Creates pending jobs and starts dispatching them to available servers.
     * volatile = make latest variable value visible between threads.
     * dispatch = send work/request/executionId to a server/service.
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

        //compare original servers with refreshed servers later
        //refreshedAvailableServers vs currentDispatchServers
        //This does not yet add new servers during processing.
       // this.currentDispatchServers = List.copyOf(servers);

        if (!pendingJobRanges.isEmpty() || !activeServers.isEmpty()) {
            logger.warn("Another dispatch is already running. Pending jobs={}, active servers={}",
                    pendingJobRanges.size(),
                    activeServers.size());
            return;
        }

        /**
         * Stores the available servers received from JobSchedulerService at the start of dispatch.
         */


        jobs.sort(Comparator.comparingInt(job ->
                job.getPriority() == null ? Integer.MAX_VALUE : job.getPriority()
        ));

        int totalBeneficiaries = beneficiaryService.getCount();

        if (totalBeneficiaries <= 0) {
            logger.warn("No beneficiaries found to process");
            return;
        }

        int chunkSize = (int) Math.ceil((double) totalBeneficiaries / servers.size());

        logger.info("Total beneficiaries = {}, chunk per server = {}", totalBeneficiaries, chunkSize);

        //Prepare all pending jobs in memory.
        preparePendingJobs(jobs, servers, totalBeneficiaries, chunkSize);

        //Loop over available servers
        dispatchNextForAllServers(servers);
    }

    /**
     * Prepares pending work in memory using dynamic range based on server count.
     * @param jobs jobs to execute
     * @param servers available executor servers
     * @param totalBeneficiaries total beneficiaries count
     * @param chunkSize chunk size per server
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
     * Sends one pending job to each available server.
     *Then Manager loops over the available servers.
     * Each server takes one pending job from the global queue
     * @param servers available executor servers
     */
    private void dispatchNextForAllServers(List<JobServerDetails> servers) {
        for (JobServerDetails server : servers) {
            dispatchNextForServer(server);
        }
    }

    /**
     * Sends the next pending job to the given server if the server is free.
     * For each server:
     *    - take one pending job
     *    - create audit
     *    - create executionId
     *    - start async request to Executor
     * @param server executor server
     */
    private void dispatchNextForServer(JobServerDetails server) {
        String serverName = server.getServerName();
//
//        //here if we not cleanup the same server will blocked and No next execution will be sent to that server.
//        if (!activeServers.add(serverName)) {
//            logger.info("Server {} already has active execution", serverName);
//            return;
//        }

        List<JobServerDetails> freeServers =
                auditService.filterOutProcessingServers(List.of(server));

        if (freeServers.isEmpty()) {
            logger.info("Server {} is busy based on audit status", server.getServerName());
            return;
        }

        //Take first item from queue and remove it- > range 0 - 3334 So DB will show:
        //range 0 - 3334 = FAILED
        //range 3334 - 6668 = next one to try
        //instead of BatchRequest, use Queue<PendingJob>
        PendingJobRange pendingJobRange = pendingJobRanges.poll();

        if (pendingJobRange == null) {
            logger.info("No pending jobs found for server={}", server.getServerName());
            return;
        }
//        if (pendingJobRange == null) {
//            activeServers.remove(serverName);
//            logger.info("No pending jobs found for server={}", serverName);
//            return;
//        }

        //Manager already created DB records Before sending to Executor
        JobExecutionAudit audit = createAudit(pendingJobRange, server);
        JobExecutionEntity execution = createExecution(pendingJobRange, server, audit);

        //Manager marks this server/execution as active in memory
        //activeExecutionServers.put(execution.getExecutionId(), server);

        //then send request (2 cases)
        /*
         * Important:
         * This async call only sends the executionId to Executor.
         * It does NOT mean the execution is finished.
         * The server will be released only when Executor calls the Manager callback.
         * HTTP call fails -> Executor will not process job & not call callback.
         */
        CompletableFuture.runAsync(() -> sendExecutionIdToExecutor(execution))
                //manual cleanup -> Manager had already marked them as active in memory
                //but is case failure we should remove cus Manager will keep thinking:
                //SRV_01_01 is still busy
                //executionId 300 is still running
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                      //  activeExecutionServers.remove(execution.getExecutionId());
                      //  activeServers.remove(serverName);

                        logger.error("Failed to submit executionId={} to server={}",
                                execution.getExecutionId(),
                                serverName,
                                exception);
                        //Manager may send the next pending job to the same server
                       dispatchNextForServer(server);
                    }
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
     * Sends one execution id to the Executor project.
     * @param execution execution entity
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
            //Then throw ex; sends the error back to the CompletableFuture
            //then CompletableFuture goes to whenComplete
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
     * Called by Manager callback controller when Executor finishes real processing.
     *
     * @param executionId finished execution identifier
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

        String serverName = server.getServerName();

        activeServers.remove(serverName);

        logger.info("ExecutionId={} finished on server={}. Dispatching next pending job if exists.",
                executionId,
                serverName);

        dispatchNextForServer(server);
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