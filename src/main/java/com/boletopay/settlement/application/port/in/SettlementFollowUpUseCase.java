package com.boletopay.settlement.application.port.in;

import com.boletopay.shared.messaging.SagaMessage;

public interface SettlementFollowUpUseCase {

    void query(SagaMessage.QuerySettlement cmd);

    void cancel(SagaMessage.CancelSettlement cmd);
}
