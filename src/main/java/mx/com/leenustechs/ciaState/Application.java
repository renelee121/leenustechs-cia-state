package mx.com.leenustechs.ciaState;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.context.annotation.ComponentScan;

@Slf4j
@EnableFeignClients(basePackages = "mx.com.leenustechs.ciaState")
@ComponentScan(basePackages = "mx.com.leenustechs.ciaState")
@SpringBootApplication
public class Application {
    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
        log.info("Application started successfully.");
    }
}
