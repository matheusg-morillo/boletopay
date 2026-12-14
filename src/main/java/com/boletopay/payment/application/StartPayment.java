package com.boletopay.payment.application;

import com.boletopay.payment.application.port.AccountDirectory;
import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.domain.boleto.ParsedBoleto;
import com.boletopay.payment.domain.saga.SagaRepository;
import java.util.UUID;
import org.springframework.stereotype.Service;

/**
 * Validates a payment request and starts its saga. Not transactional itself: the idempotency row, saga row and
 * ValidateBarcode outbox row commit together inside {@link SagaOrchestrator#start}, called on the orchestrator bean.
 */
@Service
public class StartPayment {

    /** state is RECEIVED when created, otherwise the current state of the original saga. */
    public record Result(UUID workflowId, boolean created, String state) {}

    private final BoletoParser parser;
    private final AccountDirectory accounts;
    private final SagaOrchestrator orchestrator;
    private final SagaRepository sagas;

    public StartPayment(BoletoParser parser, AccountDirectory accounts, SagaOrchestrator orchestrator,
            SagaRepository sagas) {
        this.parser = parser;
        this.accounts = accounts;
        this.orchestrator = orchestrator;
        this.sagas = sagas;
    }

    /**
     * @throws com.boletopay.payment.domain.boleto.InvalidBoletoException when the code does not parse
     * @throws PaymentRejectedException AMOUNT_NOT_MONETARY, ZERO_AMOUNT, UNKNOWN_ACCOUNT or IDEMPOTENCY_KEY_REUSED
     */
    public Result start(StartPaymentCommand command) {
        ParsedBoleto boleto = parser.parse(command.code());
        if (!boleto.amountIsMonetary()) {
            throw new PaymentRejectedException(PaymentRejection.AMOUNT_NOT_MONETARY);
        }
        if (boleto.amountCents() == null || boleto.amountCents() <= 0) {
            throw new PaymentRejectedException(PaymentRejection.ZERO_AMOUNT);
        }
        if (!accounts.exists(command.payerAccountId())) {
            throw new PaymentRejectedException(PaymentRejection.UNKNOWN_ACCOUNT);
        }
        var started = orchestrator.start(command.idempotencyKey(), command.payerAccountId(), boleto);
        if (started.created()) {
            return new Result(started.workflowId(), true, "RECEIVED");
        }
        String state = sagas.findById(started.workflowId()).orElseThrow().state().name();
        return new Result(started.workflowId(), false, state);
    }
}
