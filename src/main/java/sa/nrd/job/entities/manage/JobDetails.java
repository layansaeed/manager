package sa.nrd.job.entities.manage;

import com.fasterxml.jackson.annotation.JsonBackReference;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;
import sa.nrd.job.constants.JobInstanceMode;

import java.time.LocalDateTime;
import java.util.List;

@Entity
@Getter
@Setter
@Table(name = "JOB_DETAILS", schema = "EXT")
public class JobDetails {

    @Id
    @Column(name = "JOB_NAME")
    private String jobName;

    @Column(name = "JOB_DESC")
    private String jobDesc;

    /**
     * Each job has one frequency type.
     * JOB_DETAILS.FREQUENCY_NAME -> JOB_FREQUENCY.FREQUENCY_NAME
     */
    @JsonBackReference
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "FREQUENCY_NAME",
            referencedColumnName = "FREQUENCY_NAME"
    )
    private JobFrequency jobFrequency;

    @Column(name = "TEMP_TABLE")
    private String tempTable;

    @Enumerated(EnumType.STRING)
    @Column(name = "INSTANCE_MODE", nullable = false)
    private JobInstanceMode instanceMode = JobInstanceMode.MAX;

    @Column(name = "PRIORITY")
    private Integer priority;

    @Column(name = "LAST_JOB_DATE")
    private LocalDateTime lastJobDate;

    @Column(name = "ACTIVE")
    private Boolean active;

    /**
     * @OneToMany means:
     * fields do not create columns in JOB_DETAILS. They are only Java-side navigation fields
     * @JoinColumn which create new column in table
     */

    @OneToMany(mappedBy = "job", fetch = FetchType.LAZY)
    private List<JobExecutionEntity> executions;

    @OneToMany(mappedBy = "job", fetch = FetchType.LAZY)
    private List<JobExecutionAudit> audits;

    /**
     * Each job belongs to one service and each service belongs to one job.
     * JOB_DETAILS.SERVICE_NAME -> JOB_SERVICE_DETAILS.SERVICE_NAME
     * without   referencedColumnName = "SERVICE_NAME"-> JPA will automatically reference the @Id column of JobServicesEntity
     */
    @OneToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "SERVICE_NAME",
            referencedColumnName = "SERVICE_NAME",
            nullable = false
    )
    private JobServicesEntity service;

    @JsonProperty("frequency")
    public String getFrequencyName() {
        return jobFrequency != null ? jobFrequency.getFrequencyName() : null;
    }

    @JsonProperty("service")
    public String getServiceName() {
        return service != null ? service.getServiceName() : null;
    }

    public void setLastJobDate(LocalDateTime lastJobDate) {
        this.lastJobDate = lastJobDate;
    }
}