package com.boletopay.payment.adapter.out.settlement;

import com.boletopay.payment.application.port.out.CancelOutcome;
import com.boletopay.payment.application.port.out.SettlementStatus;
import com.boletopay.payment.application.port.out.SettlementStatusGateway;
import com.boletopay.payment.application.port.out.SettlementUnreachableException;
import com.boletopay.settlement.application.port.in.SettlementQueriesUseCase;
import com.boletopay.settlement.application.port.in.SettlementQueryUnavailableException;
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
        } catch (SettlementQueryUnavailableException e) {
            throw new SettlementUnreachableException(e.getMessage(), e);
        }
    }

    @Override
    public CancelOutcome cancel(String key) {
        try {
            return CancelOutcome.valueOf(settlement.cancel(key).name());
        } catch (SettlementQueryUnavailableException e) {
            throw new SettlementUnreachableException(e.getMessage(), e);
        }
    }
}
