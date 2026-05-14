package sa.nrd.job.services.manage.impl;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import sa.nrd.job.entities.manage.JobDetails;
import sa.nrd.job.repository.JobDetailsRepository;
import sa.nrd.job.services.manage.JobDetailsService;


import java.util.List;

@Service
public class JobDetailsServiceImpl implements JobDetailsService {
    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());

    private final JobDetailsRepository jobDetailsRepository;

    public JobDetailsServiceImpl(JobDetailsRepository jobDetailsRepository) {
        this.jobDetailsRepository = jobDetailsRepository;
    }

    @Override
    public List<JobDetails> findAll() {
        return jobDetailsRepository.findAll();
    }

    @Override
    public List<JobDetails> findByFrequency(String frequency) {
        //return jobDetailsRepository.findByActiveIsTrueAndJobFrequency_FrequencyName(frequency);
        return jobDetailsRepository.findByJobFrequency_FrequencyName(frequency);
    }

    @Override
    public JobDetails create(JobDetails jobDetails) {
        return jobDetailsRepository.save(jobDetails);
    }

}
