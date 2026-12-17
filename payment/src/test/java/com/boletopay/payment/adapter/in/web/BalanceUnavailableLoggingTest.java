package com.boletopay.payment.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.boletopay.payment.application.port.in.BalanceUnavailableException;
import java.net.UnknownHostException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.http.ProblemDetail;

class BalanceUnavailableLoggingTest {

  private final Logger logger = (Logger) LoggerFactory.getLogger(ApiExceptionHandler.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  @BeforeEach
  void attach() {
    appender.start();
    logger.addAppender(appender);
  }

  @AfterEach
  void detach() {
    logger.detachAppender(appender);
  }

  @Test
  void logsTheCauseAndAnswers503() {
    var e = new BalanceUnavailableException("Balance unreachable", new UnknownHostException("balance"));

    ProblemDetail pd = new ApiExceptionHandler().balanceUnavailable(e);

    assertThat(pd.getStatus()).isEqualTo(503);
    assertThat(appender.list).singleElement().satisfies(ev -> {
      assertThat(ev.getFormattedMessage()).containsIgnoringCase("balance unavailable");
      assertThat(ev.getThrowableProxy()).isNotNull();
      assertThat(ev.getThrowableProxy().getCause().getClassName()).isEqualTo(UnknownHostException.class.getName());
    });
  }
}
