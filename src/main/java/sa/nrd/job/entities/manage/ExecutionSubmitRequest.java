package sa.nrd.job.entities.manage;

public record ExecutionSubmitRequest(
        Long executionId,
        Long auditId,
        String serverName,
        String ipAddress,
        Integer portNumber
) {
}