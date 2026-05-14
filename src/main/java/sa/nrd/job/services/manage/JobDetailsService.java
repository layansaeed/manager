package sa.nrd.job.services.manage;
import sa.nrd.job.entities.manage.JobDetails;

import java.util.List;

public interface JobDetailsService {
    List<JobDetails> findAll();
    List<JobDetails> findByFrequency(String frequency);
    JobDetails create(JobDetails jobDetails);

}
