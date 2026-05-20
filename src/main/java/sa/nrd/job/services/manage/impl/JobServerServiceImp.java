package sa.nrd.job.services.manage.impl;
//
//import com.inspire.framework.ms.models.RestServiceResponse;
//import com.inspire.framework.ms.util.RESTServiceUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import sa.nrd.job.entities.manage.JobServerDetails;
import sa.nrd.job.repository.JobServerDetailsRepository;
import sa.nrd.job.services.manage.JobServerDetailsService;

import java.net.URI;
import java.util.List;
import java.util.stream.Collectors;

@Service
public class JobServerServiceImp implements JobServerDetailsService {
    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());
    private final JobServerDetailsRepository serverDetailsRepository;

    @Autowired
        private RestTemplate restTemplate;

    public JobServerServiceImp(JobServerDetailsRepository serverDetailsRepository) {
        this.serverDetailsRepository = serverDetailsRepository;
    }

    /**
     * This method to get the available source:
     * 1. Check the instance status is available or not, field in the db table  [JOB_SERVER_DETAILS]
     * 2. After that make rest call to check the liveness then return list of available resources
     */
    @Override
    public List<JobServerDetails> getReadySources() {
        List<JobServerDetails> sources = serverDetailsRepository.findByAvailableIsTrue();
        if (sources.isEmpty()) {
            logger.warn("No Ready Sources Found");
            return sources;
        }
        logger.info("Checking alive status for {} available sources", sources.size());

        List<JobServerDetails> aliveSources = sources.stream()
                .filter(this::isSourceAlive)
                .collect(Collectors.toList());

        if (aliveSources.isEmpty()) {
            logger.warn("No alive sources found after health check");
        } else {
            logger.info("Alive sources count: {}", aliveSources.size());
        }
        return aliveSources;
    }

    @Override
    public List<JobServerDetails> findByServerNameIn(List<String> serverNames) {
        return serverDetailsRepository.findByServerNameIn(serverNames);
    }

    private boolean isSourceAlive(JobServerDetails server) {
        URI uri = buildJobAliveUri(server);
        try {
            logger.info("Checking alive status for {}", uri);

            ResponseEntity<String> response =restTemplate.getForEntity(uri.toString() , String.class );
//            RestServiceResponse response = restUtils.callService(uri.toString(), false , false, null, MediaType.APPLICATION_JSON
//                    ,String.class, null , "Test call job executor");
          //  ResponseEntity<String> response = restTemplate.getForEntity(uri, String.class);

            boolean alive = response.getStatusCode().is2xxSuccessful();
            if (alive) {
                logger.info("Server {} ({}:{}) is alive", server.getServerName(), server.getIpAddress(), server.getPortNumber());
            } else {
                logger.warn("Server {} ({}:{}) returned status {}", server.getServerName(), server.getIpAddress(), server.getPortNumber(), response.getStatusCode());
            }
            return alive;
        } catch (Exception ex) {
         //   ex.printStackTrace();
            logger.error("Server {} ({}:{}) is not reachable: {}", server.getServerName(), server.getIpAddress(), server.getPortNumber(), ex.getMessage());
            return false;
        }
    }

    private URI buildJobAliveUri(JobServerDetails server) {
        return UriComponentsBuilder.newInstance()
                .scheme("http")
                .host(server.getIpAddress())
                .port(server.getPortNumber())
                .path("/v1/job-executor/alive")
                .build()
                .toUri();
    }


    @Override
    public JobServerDetails getByPortNumber(Integer portNumber) {
        return serverDetailsRepository.findByPortNumber(portNumber)
                .orElseThrow(() -> new IllegalArgumentException("Server not found for port: " + portNumber));
    }
    @Override
    public JobServerDetails getByServerName(String serverName) {
        return serverDetailsRepository.findByServerName(serverName)
                .orElseThrow(() -> new IllegalArgumentException("Server not found: " + serverName));
    }
   /* @Override
    public void updateServerStatus(JobServerDetails server, ExecutionStatus status) {
        logger.info("Updating server [{}] [{}:{}] to status [{}] ", server.getServerName(),server.getIpAddress() ,server.getPortNumber(), status);
        serverDetailsRepository.findById(server.getServerId()).ifPresent(details -> {
            details.setStatus(status);
            serverDetailsRepository.save(details);
        });
    }*/
  }

