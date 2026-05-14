package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import sa.nrd.job.entities.manage.JobDetails;

import java.util.List;
import java.util.Optional;

@Repository
public interface JobDetailsRepository extends JpaRepository<JobDetails, String> {
   Optional<JobDetails> findByJobName(String jobName);
  // List<JobDetails> findByActiveIsTrueAndJobFrequency_FrequencyName(String frequency);
   List<JobDetails> findByJobFrequency_FrequencyName(String frequency);


}
