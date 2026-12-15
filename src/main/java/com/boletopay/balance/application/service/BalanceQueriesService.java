package com.boletopay.balance.application.service;

import com.boletopay.balance.application.port.in.BalanceQueriesUseCase;
import com.boletopay.balance.application.port.out.AccountRepository;
import com.boletopay.balance.application.port.out.ReservationRepository;
import com.boletopay.balance.domain.ReservationStatus;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class BalanceQueriesService implements BalanceQueriesUseCase {

    private final AccountRepository accounts;
    private final ReservationRepository reservations;

    public BalanceQueriesService(AccountRepository accounts, ReservationRepository reservations) {
        this.accounts = accounts;
        this.reservations = reservations;
    }

    @Override
    public boolean accountExists(String accountId) {
        return accounts.exists(accountId);
    }

    /**
     * The reservation status a saga may show. A DECLINED row is the balance context's dedupe record: no funds were
     * ever held, so there is no visible reservation.
     */
    @Override
    public Optional<String> visibleReservationStatus(UUID sagaId) {
        return reservations.findBySagaId(sagaId)
                .map(r -> r.status())
                .filter(st -> st != ReservationStatus.DECLINED)
                .map(ReservationStatus::name);
    }
}
