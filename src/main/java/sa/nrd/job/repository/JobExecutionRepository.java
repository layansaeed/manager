package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import sa.nrd.job.entities.manage.JobExecutionEntity;

import java.util.List;

@Repository
public interface JobExecutionRepository extends JpaRepository<JobExecutionEntity, Long> {

    List<JobExecutionEntity> findByJob_JobName(String jobName);

    void deleteByJob_JobName(String jobName);

    void deleteByJob_JobNameAndServer_ServerName(String jobName, String serverName);
}