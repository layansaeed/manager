package sa.nrd.job.services.manage.impl;

import org.springframework.stereotype.Service;
import sa.nrd.job.entities.manage.JobServicesEntity;
import sa.nrd.job.repository.JobServicesRepository;
import sa.nrd.job.services.manage.JobServicesService;

import java.util.List;

@Service
public class JobServicesServiceImpl implements JobServicesService {

    private final JobServicesRepository repository;

    public JobServicesServiceImpl(JobServicesRepository repository) {
        this.repository = repository;
    }

    @Override
    public JobServicesEntity create(JobServicesEntity service) {
        return repository.save(service);
    }

    @Override
    public JobServicesEntity update(String serviceName, JobServicesEntity service) {
        JobServicesEntity existing = repository.findById(serviceName)
                .orElseThrow(() -> new RuntimeException("Service not found with name: " + serviceName));

        existing.setNumberOfInstance(service.getNumberOfInstance());
        existing.setDobRequired(service.getDobRequired());

        return repository.save(existing);
    }

    @Override
    public JobServicesEntity getByName(String serviceName) {
        return repository.findById(serviceName)
                .orElseThrow(() -> new RuntimeException("Service not found with name: " + serviceName));
    }

    @Override
    public List<JobServicesEntity> getAll() {
        return repository.findAll();
    }

    @Override
    public JobServicesEntity getByJobName(String jobName) {
        return repository.findByJob_JobName(jobName)
                .orElseThrow(() -> new RuntimeException("Service not found for jobName: " + jobName));
    }

    @Override
    public void delete(String serviceName) {
        repository.deleteById(serviceName);
    }
}