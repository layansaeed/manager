package sa.nrd.job.services.manage;

import sa.nrd.job.entities.manage.JobServicesEntity;

import java.util.List;

public interface JobServicesService {

    JobServicesEntity create(JobServicesEntity service);

    JobServicesEntity update(String serviceName, JobServicesEntity service);

    List<JobServicesEntity> getAll();

    JobServicesEntity getByName(String serviceName);

    JobServicesEntity getByJobName(String jobName);

    void delete(String serviceName);
}