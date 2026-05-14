package sa.nrd.job.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import sa.nrd.job.services.JobExecutorService;

@RestController
@RequestMapping("/v1/job-manager/executions")
public class ManagerController {

    private final JobExecutorService jobExecutorService;

    public ManagerController(JobExecutorService jobExecutorService) {
        this.jobExecutorService = jobExecutorService;
    }

    /**
     * Called by Executor when real processing is finished.
     *
     * @param executionId finished execution identifier
     * @return success response
     */
    @PostMapping("/{executionId}/finished")
    public ResponseEntity<?> executionFinished(@PathVariable Long executionId) {
        jobExecutorService.handleExecutionFinished(executionId);
        return ResponseEntity.ok().build();
    }
}

