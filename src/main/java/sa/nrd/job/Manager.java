package sa.nrd.job;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@ComponentScan(basePackages = {
        "sa.nrd.job",
        "com.inspire.framework.ms"
})
public class Manager {
    public static void main(String[] args) {
        SpringApplication.run(Manager.class, args);
    }
}

