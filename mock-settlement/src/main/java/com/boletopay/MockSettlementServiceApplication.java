package com.boletopay;

import java.time.Clock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Bean;

/** Runs the mock provider alone. It shares no code with the services, so it brings its own clock. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class MockSettlementServiceApplication {
  public static void main(String[] args) {
    SpringApplication.run(MockSettlementServiceApplication.class, args);
  }

  @Bean
  Clock clock() {
    return Clock.systemUTC();
  }
}
