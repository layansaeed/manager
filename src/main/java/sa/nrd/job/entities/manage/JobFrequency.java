package sa.nrd.job.entities.manage;

import com.fasterxml.jackson.annotation.JsonManagedReference;
import jakarta.persistence.*;
import lombok.Data;

import java.util.List;

@Entity
@Table(name = "JOB_FREQUENCY", schema = "EXT")
@Data
public class JobFrequency {

    @Id
    @Column(name = "FREQUENCY_NAME")
    private String frequencyName;

    @Column(name = "FREQUENCY_DESC")
    private String frequencyDesc;

    @Column(name = "CRON_EXPRESSION")
    private String cronExpression;

    /**
     * One frequency type can be used by many jobs.
     */
    @JsonManagedReference
    @OneToMany(mappedBy = "jobFrequency", fetch = FetchType.LAZY)
    private List<JobDetails> jobs;
}