package sa.nrd.job.entities.manage;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Data
@NoArgsConstructor
@AllArgsConstructor
@Table(name = "JOB_SERVICE_DETAILS", schema = "EXT")
public class JobServicesEntity {

    @Id
    @Column(name = "SERVICE_NAME")
    private String serviceName;

    @Column(name = "NUMBER_OF_INSTANCE")
    private Integer numberOfInstance;

    @Column(name = "DOB_REQUIRED")
    private Boolean dobRequired;

    /**
     * Each service belongs to a Job and each Job has one service.
     */
    @OneToOne(mappedBy = "service", fetch = FetchType.LAZY)
    private JobDetails job;
}