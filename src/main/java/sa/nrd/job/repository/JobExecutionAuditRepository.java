package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import sa.nrd.job.entities.manage.JobExecutionAudit;

import java.util.List;

@Repository
public interface JobExecutionAuditRepository extends JpaRepository<JobExecutionAudit, Long> {

    @Query("""
       SELECT a FROM JobExecutionAudit a
       WHERE a.auditId IN (
            SELECT MAX(a2.auditId)
            FROM JobExecutionAudit a2
            WHERE a2.server.serverName IN :serverNames
            GROUP BY a2.server.serverName
       )
       """)
    List<JobExecutionAudit> findLatestAuditForServers(@Param("serverNames") List<String> serverNames);
}