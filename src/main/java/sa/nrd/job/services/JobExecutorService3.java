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

@Service
public class JobExecutorService3 {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;

    public JobExecutorService3(JobExecutionAuditService auditService,
                               BeneficiaryService beneficiaryService,
                               JobExecutionService executionService) {
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
    }

    /**
     * Creates executions and sends them one by one to executor servers.
     *
     * @param jobs jobs to execute
     * @param servers available executor servers
     */
    public void dispatchJobsToServers(List<JobDetails> jobs, List<JobServerDetails> servers) {
        if (jobs == null || jobs.isEmpty()) {
            logger.warn("No jobs available at {}", Instant.now());
            return;
            //Manager stops
        }

        if (servers == null || servers.isEmpty()) {
            logger.warn("No servers available at {}", Instant.now());
            return;
            //Manager stops
        }

        jobs.sort(Comparator.comparingInt(JobDetails::getPriority));

        int totalBeneficiaries = beneficiaryService.getCount();
        //total beneficiaries / number of available servers = range per server
        int chunkSize = (int) Math.ceil((double) totalBeneficiaries / servers.size());

        logger.info("Total beneficiaries = {}, chunk per server = {}", totalBeneficiaries, chunkSize);

        for (int i = 0; i < servers.size(); i++) {
            JobServerDetails server = servers.get(i);

            int start = i * chunkSize;
            if (start >= totalBeneficiaries) {
                break;
            }

            int end = Math.min(start + chunkSize, totalBeneficiaries);

            dispatchJobsToServer(jobs, server, start, end);
        }
    }

    /**
     * Sends all jobs for one server synchronously.
     *one job and four servers -> creates four execution IDs, one per server range.
     * @param jobs jobs to execute
     * @param server executor server
     * @param start beneficiary range start
     * @param end beneficiary range end
     */
    private void dispatchJobsToServer(List<JobDetails> jobs,
                                      JobServerDetails server,
                                      int start,
                                      int end) {
        for (JobDetails job : jobs) {
            JobExecutionAudit audit = createAudit(job, server, start, end);
            JobExecutionEntity execution = createExecution(job, server, start, end, audit);

            //synchronous part: server by server
            callExecutorByExecutionId(server, execution.getExecutionId(), audit);
        }
    }

    /**
     * Creates audit record before sending execution to executor.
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
     * Creates execution record and returns the saved entity with execution id.
     *
     * @param job job details
     * @param server executor server
     * @param start beneficiary range start
     * @param end beneficiary range end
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
     * Calls executor server with one execution id and waits for response.
     *
     * @param server executor server
     * @param executionId execution identifier
     * @param audit related audit record
     */
    private void callExecutorByExecutionId(JobServerDetails server,
                                           Long executionId,
                                           JobExecutionAudit audit) {
        URI uri = buildJobExecutorUri(server, executionId);

        logger.info("[{}:{}] executing executionId={}",
                server.getServerName(),
                server.getPortNumber(),
                executionId);
//no CompletableFuture, the manager waits for this executor call to finish
// before continuing to the next execution ID
        try {
            restTemplate.postForEntity(uri, null, Void.class);

        } catch (Exception ex) {
            logger.error("Error calling server {} for executionId={}: {}",
                    server.getServerName(),
                    executionId,
                    ex.getMessage());

            auditService.updateStatus(audit.getAuditId(), ExecutionStatus.FAILED);
            throw ex;
        }
    }

    /**
     * Builds executor URI for one execution id.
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