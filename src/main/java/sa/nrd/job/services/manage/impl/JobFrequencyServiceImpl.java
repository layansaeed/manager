package sa.nrd.job.services.manage.impl;

import org.springframework.stereotype.Service;
import sa.nrd.job.entities.manage.JobFrequency;
import sa.nrd.job.repository.JobFrequencyRepository;
import sa.nrd.job.services.manage.JobFrequencyService;

import java.util.List;

@Service
public class JobFrequencyServiceImpl implements JobFrequencyService {
    private final JobFrequencyRepository jobFrequencyRepository;
    public JobFrequencyServiceImpl(JobFrequencyRepository jobFrequencyRepository) {
        this.jobFrequencyRepository = jobFrequencyRepository;
    }

    @Override
    public List<JobFrequency> getAllFrequencies() {
        return jobFrequencyRepository.findAll();
    }
}
