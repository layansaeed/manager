package sa.nrd.job.services;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.stereotype.Service;
import sa.nrd.job.entities.manage.JobDetails;
import sa.nrd.job.entities.manage.JobFrequency;
import sa.nrd.job.entities.manage.JobServerDetails;
import sa.nrd.job.services.manage.JobDetailsService;
import sa.nrd.job.services.manage.JobExecutionAuditService;
import sa.nrd.job.services.manage.JobFrequencyService;
import sa.nrd.job.services.manage.JobServerDetailsService;


import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;

@Service
public class JobSchedulerService {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final JobExecutorService jobExecutorService;
    private final JobDetailsService jobDetailsService;
    private final JobFrequencyService frequencyService;
    private final JobServerDetailsService serverService;
    private final JobExecutionAuditService jobExecutionAuditService;

    private final TaskScheduler scheduler;
    private final Map<String, ScheduledFuture<?>> scheduledTasks = new ConcurrentHashMap<>();

    public JobSchedulerService(JobExecutorService jobExecutorService, JobDetailsService jobDetailsService, JobFrequencyService frequencyService,
                               JobServerDetailsService serverService, JobExecutionAuditService jobExecutionAuditService, TaskScheduler scheduler) {
        this.jobExecutorService = jobExecutorService;
        this.jobDetailsService = jobDetailsService;
        this.frequencyService = frequencyService;
        this.serverService = serverService;
        this.jobExecutionAuditService = jobExecutionAuditService;
        this.scheduler = scheduler;
    }

    @PostConstruct
    public void init() {
        logger.info("Initializing Scheduler Service");
        scheduleJobByFrequency();
    }

    public void scheduleJobByFrequency() {
        List<JobFrequency> frequencies = frequencyService.getAllFrequencies();

        for (JobFrequency frequency : frequencies) {
            String cronExpression = frequency.getCronExpression();

            if (StringUtils.isEmpty(cronExpression) || !isValidCron(cronExpression)) {
                logger.warn("Invalid cron expression '{}' for frequency '{}'", cronExpression, frequency.getFrequencyName());
                continue;
            }

            Runnable task = () -> runFrequencyGroup(frequency);

            CronTrigger trigger = new CronTrigger(cronExpression);
            ScheduledFuture<?> future = scheduler.schedule(task, trigger);
            scheduledTasks.put(frequency.getFrequencyName(), future);

            logger.info("Scheduled '{}' with cron '{}'", frequency.getFrequencyName(), cronExpression);
        }
    }

    private void runFrequencyGroup(JobFrequency frequency) {
        logger.info("Running jobs for frequency {}", frequency.getFrequencyName());
        List<JobDetails> jobs = jobDetailsService.findByFrequency(frequency.getFrequencyName());
        if (jobs.isEmpty()) {
            logger.info("No jobs found for frequency {}", frequency.getFrequencyName());
            return;
        }

        //-> /alive is called here
        //RETURN live instance
        List<JobServerDetails> readyServers = serverService.getReadySources();
        if (readyServers.isEmpty()) {
            logger.warn("No READY servers available for frequency {}", frequency.getFrequencyName());
            return;
        }

        //Busy-server check is called here
        //now after retrieve the live instances check if any of them exist in table
        // [JOB_EXECUTION_AUDIT] with status processing if yes remove it
        //get latest audit per server
        //return Available servers
        List<JobServerDetails> availableServers = jobExecutionAuditService.filterOutProcessingServers(readyServers);
        // Run all jobs in one batch per server
        jobExecutorService.dispatchJobsToServers(jobs, availableServers,readyServers);
    }

    private boolean isValidCron(String expression) {
        try {
            CronExpression.parse(expression);
            return true;
        } catch (Exception ex) {
            logger.error("Invalid cron expression {}", expression, ex);
            return false;
        }
    }

    @PreDestroy
    public void destroy() {
        cancelAllSchedules();
    }

    private void cancelAllSchedules() {
        scheduledTasks.values().forEach(task -> task.cancel(false));
        scheduledTasks.clear();
    }
}
