package com.boletopay;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationExcludeFilter;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.context.TypeExcludeFilter;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Runs every context in one process. The service modules' own application classes sit in this package
 * too, so the scan leaves them out: otherwise their beans (mock-settlement's Clock, for one) would be
 * registered twice.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
@EnableScheduling
@ConfigurationPropertiesScan("com.boletopay")
@ComponentScan(basePackages = "com.boletopay", excludeFilters = {
    // The two filters @SpringBootApplication brings: without TypeExcludeFilter, test-only controllers
    // nested in test classes (payment's test-jar) would be scanned into the IT context.
    @ComponentScan.Filter(type = FilterType.CUSTOM, classes = TypeExcludeFilter.class),
    @ComponentScan.Filter(type = FilterType.CUSTOM, classes = AutoConfigurationExcludeFilter.class),
    @ComponentScan.Filter(type = FilterType.REGEX, pattern = "com\\.boletopay\\.\\w+ServiceApplication") })
public class BoletoPayApplication {
  public static void main(String[] args) {
    SpringApplication.run(BoletoPayApplication.class, args);
  }
}
