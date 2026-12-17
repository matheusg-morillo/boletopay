package com.boletopay.balance.application.service;

import com.boletopay.balance.application.port.in.CaptureReservationUseCase;
import com.boletopay.balance.application.port.out.ReservationRepository;
import com.boletopay.balance.domain.ReservationStatus;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CaptureReservationService implements CaptureReservationUseCase {

  private final ReservationRepository reservations;
  private final EventPublisher outbox;
  private final Clock clock;

  public CaptureReservationService(ReservationRepository reservations, EventPublisher outbox, Clock clock) {
    this.reservations = reservations;
    this.outbox = outbox;
    this.clock = clock;
  }

  @Override
  @Transactional
  public void capture(SagaMessage.CaptureReservation cmd) {
    // A duplicate repeats the answer: the orchestrator resends until it hears it.
    if (reservations.capture(cmd.sagaId(), clock.instant().truncatedTo(ChronoUnit.MICROS))
        || reservations.findBySagaId(cmd.sagaId())
            .filter(r -> r.status() == ReservationStatus.CAPTURED).isPresent()) {
      outbox.append(new SagaMessage.ReservationCaptured(cmd.sagaId()));
    }
  }
}
