package sa.nrd.job.entities.manage;

import jakarta.persistence.*;
import lombok.*;

import java.time.LocalDateTime;
import java.util.List;

@Entity
@Table(name = "JOB_SERVER_DETAILS", schema = "EXT")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class JobServerDetails {

    @Id
    @Column(name = "SERVER_NAME")
    private String serverName;

    @Column(name = "IP_ADDRESS")
    private String ipAddress;

    @Column(name = "PORT_NUMBER")
    private Integer portNumber;

    @Column(name = "INSTANCE_NAME")
    private String instanceName;

    @Column(name = "AVAILABLE")
    private Boolean available;

    @Column(name = "CREATED_DATE")
    private LocalDateTime createDate;

    @Column(name = "NOTES")
    private String notes;

    @OneToMany(mappedBy = "server", fetch = FetchType.LAZY)
    private List<JobExecutionAudit> audits;
}