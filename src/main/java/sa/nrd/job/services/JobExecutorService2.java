package sa.nrd.job.services;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.dto.JobExecutorBatchRequest;
import sa.nrd.job.dto.JobExecutorRequest;
import sa.nrd.job.entities.manage.JobDetails;
import sa.nrd.job.entities.manage.JobExecutionAudit;
import sa.nrd.job.entities.manage.JobExecutionEntity;
import sa.nrd.job.entities.manage.JobServerDetails;
import sa.nrd.job.services.manage.JobExecutionAuditService;
import sa.nrd.job.services.manage.JobExecutionService;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
public class JobExecutorService2 {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final RestTemplate restTemplate = new RestTemplate();

    private final JobExecutionAuditService auditService;
    private final BeneficiaryService beneficiaryService;
    private final JobExecutionService executionService;

    public JobExecutorService2(JobExecutionAuditService auditService, BeneficiaryService beneficiaryService, JobExecutionService executionService) {
        this.auditService = auditService;
        this.beneficiaryService = beneficiaryService;
        this.executionService = executionService;
    }

    public void dispatchJobsToServers(List<JobDetails> jobs, List<JobServerDetails> servers) {
        if (servers.isEmpty()) {
            logger.warn("No servers available at {}", Instant.now());
            return;
        }
        // Sort jobs by priority
        jobs.sort(Comparator.comparingInt(JobDetails::getPriority));

        int totalBeneficiaries = beneficiaryService.getCount();
        int chunkSize = (int) Math.ceil((double) totalBeneficiaries / servers.size());

        logger.info("Total beneficiaries = {}, chunk per server = {}", totalBeneficiaries, chunkSize);

        List<CompletableFuture<Void>> futures = new ArrayList<>();

        for (int i = 0; i < servers.size(); i++) {

            JobServerDetails server = servers.get(i);

            // check job input if not national id then skip
            int start = i * chunkSize;
            if (start >= totalBeneficiaries) break;

            int end = Math.min(start + chunkSize, totalBeneficiaries);

           //Prepare batch request
          //List<JobExecutorRequest> jobRequests = new ArrayList<>();
            List<JobExecutorRequest> jobRequests = new ArrayList<>();

            // We will store audits in case we need them in callExecutorBatch
            List<JobExecutionAudit> auditsForThisServer = new ArrayList<>();

            for (JobDetails job : jobs) {
                //INSERT AUDIT RECORD FOR THIS JOB + THIS SERVER
                JobExecutionAudit audit = auditService.saveAudit(job, server, (long) start, (long) end, ExecutionStatus.PROCESSING.name() /*Initial status*/ );
                auditsForThisServer.add(audit);
                // Add this job into request batch
               //Add record in the Job execution table
                JobExecutionEntity execution = new JobExecutionEntity(
                         job ,server, (long) start,(long) end , audit);
                executionService.createExecution(execution);

                jobRequests.add(new JobExecutorRequest(execution.getExecutionId()));
            }

            // Now build the whole batch
            JobExecutorBatchRequest batch = new JobExecutorBatchRequest(jobRequests);

            batch.jobs().forEach(j -> {
                System.out.println("-----------------");
                System.out.println("execution id is: " +j.executionId());
                System.out.println("-----------------");
            });
            //Call executor async, passing all audits for this server
            futures.add(CompletableFuture.runAsync(() ->
                    callExecutorBatch(server, batch, auditsForThisServer)));
        }

    }

    private void callExecutorBatch(JobServerDetails server,
                                   JobExecutorBatchRequest batch,
                                   List<JobExecutionAudit> audits
    ) {
        URI uri = buildJobExecutorUri(server);
        logger.info("[{}:{}] executing batch with {} jobs", server.getServerName(), server.getPortNumber(), batch.jobs().size());
        try {
            // Call the executor server
            restTemplate.postForEntity(uri, batch, Void.class);
            // Do NOT set SUCCESS here
            // SUCCESS must come from the EXECUTOR MODULE after job finishes
        } catch (Exception ex) {
            logger.error("Error calling server {}: {}", server.getServerName(), ex.getMessage());
            for (JobExecutionAudit audit : audits) {
                auditService.updateStatus(audit.getAuditId(), ExecutionStatus.FAILED);
            }
        }
    }


    private URI buildJobExecutorUri(JobServerDetails server) {
        return UriComponentsBuilder.newInstance()
                .scheme("http")
                .host(server.getIpAddress())
                .port(server.getPortNumber())
                .path("/v1/job-executor")
                .build()
                .toUri();
    }

}

