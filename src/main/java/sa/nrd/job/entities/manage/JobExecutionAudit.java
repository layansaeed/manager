package sa.nrd.job.entities.manage;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "JOB_EXECUTION_AUDIT", schema = "EXT")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class JobExecutionAudit {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "AUDIT_ID")
    private Long auditId;

    /**
     * Many audit rows belong to one job.
     */
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "JOB_NAME",
            referencedColumnName = "JOB_NAME",
            nullable = false
    )
    private JobDetails job;

    /**
     * Many audit rows belong to one server.
     */
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "SERVER_NAME",
            referencedColumnName = "SERVER_NAME",
            nullable = false
    )
    private JobServerDetails server;

    @Column(name = "NIN_RANGE_START")
    private Long ninRangeStart;

    @Column(name = "NIN_RANGE_END")
    private Long ninRangeEnd;

    /**
     * Many audit rows have one status from JOB_EXECUTION_STATUS.
     */
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "STATUS",
            referencedColumnName = "STATUS",
            nullable = false
    )
    private JobExecutionStatus status;

    @Column(name = "START_TIME")
    private LocalDateTime startTime;

    @Column(name = "END_TIME")
    private LocalDateTime endTime;

    @Column(name = "RECORD_COUNT")
    private Integer recordCount;

//    @Column(name = "CONSUMED_BY")
//    private LocalDateTime consumedBy;

        @Column(name = "CONSUMED_BY")
        private String consumedBy;

    public JobExecutionAudit(JobDetails job,
                             JobServerDetails server,
                             Long ninRangeStart,
                             Long ninRangeEnd,
                             JobExecutionStatus status) {
        this.job = job;
        this.server = server;
        this.ninRangeStart = ninRangeStart;
        this.ninRangeEnd = ninRangeEnd;
        this.status = status;
        this.startTime = LocalDateTime.now();
    }
}