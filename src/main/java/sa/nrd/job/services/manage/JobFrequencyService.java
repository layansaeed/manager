package sa.nrd.job.services.manage;

import sa.nrd.job.entities.manage.JobFrequency;

import java.util.List;

public interface JobFrequencyService {
    List<JobFrequency> getAllFrequencies();
}
