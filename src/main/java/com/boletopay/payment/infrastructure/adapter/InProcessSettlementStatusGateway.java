package com.boletopay.payment.infrastructure.adapter;

import com.boletopay.payment.application.port.CancelOutcome;
import com.boletopay.payment.application.port.SettlementStatus;
import com.boletopay.payment.application.port.SettlementStatusGateway;
import com.boletopay.payment.application.port.SettlementUnreachableException;
import com.boletopay.settlement.application.port.in.SettlementQueriesUseCase;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import org.springframework.stereotype.Component;

/** Answers {@link SettlementStatusGateway} from the settlement context, translating its enums and exception. */
@Component
public class InProcessSettlementStatusGateway implements SettlementStatusGateway {

    private final SettlementQueriesUseCase settlement;

    public InProcessSettlementStatusGateway(SettlementQueriesUseCase settlement) {
        this.settlement = settlement;
    }

    @Override
    public SettlementStatus query(String key) {
        try {
            return SettlementStatus.valueOf(settlement.query(key).name());
        } catch (SettlementUnavailableException e) {
            throw new SettlementUnreachableException(e.getMessage(), e);
        }
    }

    @Override
    public CancelOutcome cancel(String key) {
        try {
            return CancelOutcome.valueOf(settlement.cancel(key).name());
        } catch (SettlementUnavailableException e) {
            throw new SettlementUnreachableException(e.getMessage(), e);
        }
    }
}
