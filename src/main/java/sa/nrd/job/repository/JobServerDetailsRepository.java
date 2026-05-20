package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import sa.nrd.job.entities.manage.JobServerDetails;

import java.util.List;
import java.util.Optional;

@Repository
public interface JobServerDetailsRepository extends JpaRepository<JobServerDetails, String> {

        List<JobServerDetails> findByAvailableIsTrue();
        Optional<JobServerDetails> findByServerName(String serverName);
        Optional<JobServerDetails> findByPortNumber(Integer portNumber);
        List<JobServerDetails> findByServerNameIn(List<String> serverNames);
}