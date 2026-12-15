package com.boletopay.payment.adapter.out.balance;

import com.boletopay.balance.application.port.in.BalanceQueriesUseCase;
import com.boletopay.payment.application.port.out.ReservationStatusQuery;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Component;

/** Answers {@link ReservationStatusQuery} from the balance context, which already hides DECLINED rows. */
@Component
public class InProcessReservationStatusQuery implements ReservationStatusQuery {

    private final BalanceQueriesUseCase balance;

    public InProcessReservationStatusQuery(BalanceQueriesUseCase balance) {
        this.balance = balance;
    }

    @Override
    public Optional<String> statusOf(UUID sagaId) {
        return balance.visibleReservationStatus(sagaId);
    }
}
