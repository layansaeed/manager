package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import sa.nrd.job.entities.manage.JobServicesEntity;

import java.util.Optional;

@Repository
public interface JobServicesRepository extends JpaRepository<JobServicesEntity, String> {

    Optional<JobServicesEntity> findByServiceName(String serviceName);

    Optional<JobServicesEntity> findByJob_JobName(String jobName);
}