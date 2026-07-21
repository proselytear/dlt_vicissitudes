package tech.prozy.dlt.operations;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class DltOperationsApplication {
    public static void main(String[] args) {
        SpringApplication.run(DltOperationsApplication.class, args);
    }
}
