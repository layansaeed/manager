package sa.nrd.job.entities.manage;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "JOB_PENDING_EXECUTION", schema = "EXT")
@Getter
@NoArgsConstructor
public class JobPendingExecution {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "PENDING_ID")
    private Long pendingId;

    /**
     * Pending execution belongs to one JOB_EXECUTION row.
     * EXECUTION_ID is FK to JOB_EXECUTION.EXECUTION_ID.
     */
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(
            name = "EXECUTION_ID",
            referencedColumnName = "EXECUTION_ID",
            nullable = false
    )
    private JobExecutionEntity execution;

    @Column(name = "CREATED_AT", nullable = false)
    private LocalDateTime createdAt;

    public JobPendingExecution(JobExecutionEntity execution) {
        this.execution = execution;
        this.createdAt = LocalDateTime.now();
    }

    public Long getExecutionId() {
        return execution.getExecutionId();
    }
}