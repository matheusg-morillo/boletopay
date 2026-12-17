package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.net.UnknownHostException;
import org.slf4j.LoggerFactory;

import com.boletopay.payment.application.port.in.BalanceUnavailableException;
import com.boletopay.payment.application.port.in.GetPaymentStatusUseCase.PaymentStatus;
import com.boletopay.payment.application.port.out.ReservationStatusQuery;
import com.boletopay.payment.application.service.StartPaymentServiceTest.FakeSagas;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class GetPaymentStatusServiceTest {

  @Test
  void balanceDownShowsUnknownReservation() {
    var sagas = new FakeSagas();
    UUID id = UUID.randomUUID();
    Instant now = Instant.parse("2026-01-15T12:00:00Z");
    sagas.insert(new Saga(id, SagaState.RESERVED_BALANCE, null, "TEST", "0", 15_000, "ACC", null, 0, 0, now, now,
        now, now));
    ReservationStatusQuery down = sagaId -> {
      throw new BalanceUnavailableException("down", new UnknownHostException("balance"));
    };
    Logger logger = (Logger) LoggerFactory.getLogger(GetPaymentStatusService.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);

    PaymentStatus status;
    try {
      status = new GetPaymentStatusService(sagas, down).status(id);
    } finally {
      logger.detachAppender(appender);
    }

    assertThat(status.reservation()).isEqualTo("UNKNOWN");
    assertThat(status.saga().id()).isEqualTo(id);
    assertThat(appender.list).singleElement().satisfies(ev -> {
      assertThat(ev.getLevel()).isEqualTo(Level.WARN);
      assertThat(ev.getThrowableProxy().getCause().getClassName()).isEqualTo(UnknownHostException.class.getName());
    });
  }
}
