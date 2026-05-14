package sa.nrd.job.services.manage.impl;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import sa.nrd.job.constants.ExecutionStatus;
import sa.nrd.job.entities.manage.JobDetails;
import sa.nrd.job.entities.manage.JobExecutionAudit;
import sa.nrd.job.entities.manage.JobExecutionStatus;
import sa.nrd.job.entities.manage.JobServerDetails;
import sa.nrd.job.repository.JobExecutionAuditRepository;
import sa.nrd.job.repository.JobExecutionStatusRepository;
import sa.nrd.job.services.manage.JobExecutionAuditService;

import java.util.*;
import java.util.stream.Collectors;

@Service
@Transactional
public class JobExecutionAuditServiceImpl implements JobExecutionAuditService {
    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final JobExecutionAuditRepository auditRepository;
    private final JobExecutionStatusRepository statusRepository;

    public JobExecutionAuditServiceImpl(JobExecutionAuditRepository auditRepository,
                                        JobExecutionStatusRepository statusRepository) {
        this.auditRepository = auditRepository;
        this.statusRepository = statusRepository;
    }

    @Override
    public JobExecutionAudit saveAudit(JobDetails job, JobServerDetails server, Long ninRangeStart, Long ninRangeEnd, String status) {
        try {
            JobExecutionStatus successStatus = statusRepository.findById(ExecutionStatus.PREPARING).orElseThrow();

            JobExecutionAudit saved = auditRepository.save(new JobExecutionAudit(job
                    , server, ninRangeStart, ninRangeEnd, successStatus));
            logger.info("JobExecutionAudit saved for job '{}' on server '{}', status={}", job.getJobName(), server.getServerName(), status);
            return saved;
        } catch (Exception ex) {
            logger.error("Failed to save JobExecutionAudit for job '{}': {}", job.getJobName(), ex.getMessage());
            throw ex;
        }
    }

    @Override
    public void updateStatus(Long auditId, ExecutionStatus status) {
        auditRepository.findById(auditId).ifPresent(audit -> {
            audit.setStatus(statusRepository.findByStatus(status));
            auditRepository.save(audit);
        });

    }
    @Override
    public List<JobServerDetails> filterOutProcessingServers(List<JobServerDetails> servers) {

        logger.info(" Filtering busy servers from input list. Total servers received: {}", servers.size());

        // extract serverIds from server objects
        List<String> serverNames = servers.stream()
                .map(JobServerDetails::getServerName)
                .toList();

        logger.debug("Extracted server Names: {}", serverNames);

        // Get the latest audit for each server name
        List<JobExecutionAudit> latestAudits =
                auditRepository.findLatestAuditForServers(serverNames);

        logger.info("Latest audit records retrieved: {}", latestAudits.size());

        // statuses that indicate server is busy
        Set<ExecutionStatus> notAllowed = Set.of(
                ExecutionStatus.PROCESSING,
                ExecutionStatus.PREPARING
        );

        // step 2: collect busy serverString
        Set<String> busyServerIds = latestAudits.stream()
                .filter(a -> notAllowed.contains(a.getStatus().getStatus()))
                .map(a -> a.getServer().getServerName())
                .collect(Collectors.toSet());

        logger.info("Busy server IDs found (PROCESSING/PREPARING): {}", busyServerIds);

        // step 3: return only servers that are NOT busy
        List<JobServerDetails> freeServers = servers.stream()
                .filter(s -> !busyServerIds.contains(s.getServerName()))
                .toList();

        logger.info("Available servers after filtering: {}", freeServers.size());
        logger.debug("Final available server IDs: {}",
                freeServers.stream().map(JobServerDetails::getServerName).toList()
        );

        return freeServers;
    }


}
