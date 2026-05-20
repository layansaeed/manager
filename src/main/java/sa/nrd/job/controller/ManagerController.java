package sa.nrd.job.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import sa.nrd.job.services.JobExecutorService;
import sa.nrd.job.services.JobExecutorService1;

@RestController
@RequestMapping("/v1/job-manager")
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

        /**
         *
         * Called by Executor when it starts or becomes available.
         */
        @PostMapping("/executor-servers/{serverPort}/available")
        public ResponseEntity<Void> handleExecutorAvailable(@PathVariable Integer serverPort) {
            jobExecutorService.handleExecutorAvailable(serverPort);
            return ResponseEntity.ok().build();
        }

}


