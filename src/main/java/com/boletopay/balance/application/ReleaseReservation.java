package com.boletopay.balance.application;

import com.boletopay.balance.domain.AccountRepository;
import com.boletopay.balance.domain.Reservation;
import com.boletopay.balance.domain.ReservationRepository;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReleaseReservation {

    private final AccountRepository accounts;
    private final ReservationRepository reservations;
    private final EventPublisher outbox;
    private final Clock clock;

    public ReleaseReservation(AccountRepository accounts, ReservationRepository reservations, EventPublisher outbox,
            Clock clock) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.outbox = outbox;
        this.clock = clock;
    }

    @Transactional
    public void release(SagaMessage.ReleaseReservation cmd) {
        Optional<Reservation> r = reservations.findBySagaId(cmd.sagaId());
        if (r.isEmpty()) {
            return;
        }
        if (reservations.release(cmd.sagaId(), clock.instant().truncatedTo(ChronoUnit.MICROS))) {
            accounts.credit(r.get().accountId(), r.get().amountCents());
            outbox.append(new SagaMessage.ReservationReleased(cmd.sagaId()));
        }
    }
}
