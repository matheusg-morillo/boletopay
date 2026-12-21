package com.boletopay.payment.adapter.in.scheduling;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.config.ReconciliationProperties;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.ScheduledAnnotationBeanPostProcessor;
import org.springframework.scheduling.config.FixedDelayTask;

class ReconciliationSchedulerTest {

  @Configuration
  @EnableScheduling
  static class Scheduling {
  }

  // The interval default lives in the @Scheduled placeholder and in ReconciliationProperties.
  private static final ReconciliationProperties DEFAULTS = new Binder(new MapConfigurationPropertySource(Map.of()))
      .bindOrCreate("reconciliation", ReconciliationProperties.class);

  private final ApplicationContextRunner runner = new ApplicationContextRunner()
      .withUserConfiguration(Scheduling.class)
      .withBean(ReconcileSettlementsUseCase.class, () -> () -> 0)
      .withBean(ReconciliationProperties.class, () -> DEFAULTS)
      .withBean(ReconciliationScheduler.class);

  @Test
  void runsEverySecondByDefault() {
    assertThat(DEFAULTS.interval()).isEqualTo(Duration.ofSeconds(1));
    runner.run(context -> assertThat(delayOf(context.getBean(ScheduledAnnotationBeanPostProcessor.class)))
        .isEqualTo(DEFAULTS.interval()));
  }

  @Test
  void intervalIsReadFromConfiguration() {
    runner.withPropertyValues("reconciliation.interval=3s")
        .run(context -> assertThat(delayOf(context.getBean(ScheduledAnnotationBeanPostProcessor.class)))
            .isEqualTo(Duration.ofSeconds(3)));
  }

  private static Duration delayOf(ScheduledAnnotationBeanPostProcessor scheduling) {
    assertThat(scheduling.getScheduledTasks()).hasSize(1);
    return ((FixedDelayTask) scheduling.getScheduledTasks().iterator().next().getTask()).getIntervalDuration();
  }
}
