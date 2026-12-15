package com.boletopay.balance.application.service;

import com.boletopay.balance.application.port.in.ReserveBalanceUseCase;
import com.boletopay.balance.application.port.out.AccountRepository;
import com.boletopay.balance.application.port.out.ReservationRepository;
import com.boletopay.balance.domain.Reservation;
import com.boletopay.balance.domain.ReservationStatus;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReserveBalanceService implements ReserveBalanceUseCase {

    private final AccountRepository accounts;
    private final ReservationRepository reservations;
    private final EventPublisher outbox;
    private final Clock clock;

    public ReserveBalanceService(AccountRepository accounts, ReservationRepository reservations, EventPublisher outbox,
            Clock clock) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.outbox = outbox;
        this.clock = clock;
    }

    @Override
    @Transactional
    public void reserve(SagaMessage.ReserveBalance cmd) {
        Optional<Reservation> existing = reservations.findBySagaId(cmd.sagaId());
        if (existing.isPresent()) {
            // A duplicate repeats the original answer and never touches the balance again.
            outbox.append(existing.get().status() == ReservationStatus.DECLINED
                    ? new SagaMessage.InsufficientFunds(cmd.sagaId())
                    : new SagaMessage.BalanceReserved(cmd.sagaId()));
            return;
        }
        var now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        if (accounts.debitIfSufficient(cmd.accountId(), cmd.amountCents())) {
            reservations.insertHeld(cmd.sagaId(), cmd.accountId(), cmd.amountCents(), now);
            outbox.append(new SagaMessage.BalanceReserved(cmd.sagaId()));
        } else {
            if (accounts.exists(cmd.accountId())) {
                reservations.insertDeclined(cmd.sagaId(), cmd.accountId(), cmd.amountCents(), now);
            }
            outbox.append(new SagaMessage.InsufficientFunds(cmd.sagaId()));
        }
    }
}
