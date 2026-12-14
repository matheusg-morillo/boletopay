package com.boletopay.participant;

import com.boletopay.ledger.AccountRepository;
import com.boletopay.ledger.ReservationRepository;
import com.boletopay.messaging.SagaMessage;
import com.boletopay.outbox.OutboxWriter;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class BalanceParticipant {

    private final AccountRepository accounts;
    private final ReservationRepository reservations;
    private final OutboxWriter outbox;
    private final Clock clock;

    public BalanceParticipant(AccountRepository accounts, ReservationRepository reservations, OutboxWriter outbox,
            Clock clock) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.outbox = outbox;
        this.clock = clock;
    }

    @Transactional
    public void reserve(SagaMessage.ReserveBalance cmd) {
        if (reservations.findBySagaId(cmd.sagaId()).isPresent()) {
            outbox.append(new SagaMessage.BalanceReserved(cmd.sagaId()));
            return;
        }
        if (accounts.debitIfSufficient(cmd.accountId(), cmd.amountCents())) {
            reservations.insertHeld(cmd.sagaId(), cmd.accountId(), cmd.amountCents(),
                    clock.instant().truncatedTo(ChronoUnit.MICROS));
            outbox.append(new SagaMessage.BalanceReserved(cmd.sagaId()));
        } else {
            outbox.append(new SagaMessage.InsufficientFunds(cmd.sagaId()));
        }
    }

    @Transactional
    public void capture(SagaMessage.CaptureReservation cmd) {
        if (reservations.capture(cmd.sagaId(), clock.instant().truncatedTo(ChronoUnit.MICROS))) {
            outbox.append(new SagaMessage.ReservationCaptured(cmd.sagaId()));
        }
    }

    @Transactional
    public void release(SagaMessage.ReleaseReservation cmd) {
        Optional<ReservationRepository.Reservation> r = reservations.findBySagaId(cmd.sagaId());
        if (r.isEmpty()) {
            return;
        }
        if (reservations.release(cmd.sagaId(), clock.instant().truncatedTo(ChronoUnit.MICROS))) {
            accounts.credit(r.get().accountId(), r.get().amountCents());
            outbox.append(new SagaMessage.ReservationReleased(cmd.sagaId()));
        }
    }
}
