package com.boletopay.balance.application;

import com.boletopay.balance.domain.AccountRepository;
import com.boletopay.balance.domain.ReservationRepository;
import com.boletopay.balance.domain.ReservationStatus;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class BalanceQueries {

    private final AccountRepository accounts;
    private final ReservationRepository reservations;

    public BalanceQueries(AccountRepository accounts, ReservationRepository reservations) {
        this.accounts = accounts;
        this.reservations = reservations;
    }

    public boolean accountExists(String accountId) {
        return accounts.exists(accountId);
    }

    /**
     * The reservation status a saga may show. A DECLINED row is the balance context's dedupe record: no funds were
     * ever held, so there is no visible reservation.
     */
    public Optional<String> visibleReservationStatus(UUID sagaId) {
        return reservations.findBySagaId(sagaId)
                .map(r -> r.status())
                .filter(st -> st != ReservationStatus.DECLINED)
                .map(ReservationStatus::name);
    }
}
