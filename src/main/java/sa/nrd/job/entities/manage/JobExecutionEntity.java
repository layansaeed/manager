package sa.nrd.job.entities.manage;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "JOB_EXECUTION", schema = "EXT")
@Getter
@Setter
@NoArgsConstructor


public class JobExecutionEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "EXECUTION_ID")
    private Long executionId;

    @Column(name = "NIN_RANGE_START")
    private Long ninRangeStart;

    @Column(name = "NIN_RANGE_END")
    private Long ninRangeEnd;

    /**
     * Execution belongs to one audit record.
     * AUDIT_ID is now a real FK.
     */
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "AUDIT_ID",
            referencedColumnName = "AUDIT_ID"
    )
    private JobExecutionAudit audit;

    /**
     * New FK: JOB_NAME instead of JOB_ID.
     */
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "JOB_NAME",
            referencedColumnName = "JOB_NAME",
            nullable = false
    )
    private JobDetails job;

    /**
     * New FK: SERVER_NAME instead of SERVER_ID.
     */
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(
            name = "SERVER_NAME",
            referencedColumnName = "SERVER_NAME",
            nullable = false
    )
    private JobServerDetails server;

    public JobExecutionEntity( JobDetails job,JobServerDetails server,Long ninRangeStart,
                              Long ninRangeEnd,
                              JobExecutionAudit audit) {
        this.audit = audit;
        this.server = server;
        this.job = job;
        this.ninRangeEnd = ninRangeEnd;
        this.ninRangeStart = ninRangeStart;
    }
//    public JobExecutionEntity() {
//
//    }

}