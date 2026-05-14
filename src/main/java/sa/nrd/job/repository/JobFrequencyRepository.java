package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import sa.nrd.job.entities.manage.JobFrequency;

@Repository
public interface JobFrequencyRepository extends JpaRepository<JobFrequency, String> {
    JobFrequency findByFrequencyName(String frequencyName);
}