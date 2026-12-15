package com.boletopay.balance.application.port.in;

import java.util.Optional;
import java.util.UUID;

public interface BalanceQueriesUseCase {

    boolean accountExists(String accountId);

    /**
     * The reservation status a saga may show. A DECLINED row is the balance context's dedupe record: no funds were
     * ever held, so there is no visible reservation.
     */
    Optional<String> visibleReservationStatus(UUID sagaId);
}
