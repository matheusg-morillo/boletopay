package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.PaymentRejectedException;
import com.boletopay.payment.application.port.in.PaymentRejection;
import com.boletopay.payment.application.port.in.StartPaymentCommand;
import com.boletopay.payment.application.port.in.StartPaymentUseCase;
import com.boletopay.payment.application.port.out.AccountDirectory;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.domain.boleto.ParsedBoleto;
import java.util.UUID;
import org.springframework.stereotype.Service;

/**
 * Validates a payment request and starts its saga. Not transactional itself:
 * the idempotency row, saga row and
 * ValidateBarcode outbox row commit together inside
 * {@link SagaOrchestratorService#start}, called on the orchestrator bean.
 */
@Service
public class StartPaymentService implements StartPaymentUseCase {

  private final BoletoParser parser;
  private final AccountDirectory accounts;
  private final SagaOrchestratorService orchestrator;
  private final SagaRepository sagas;

  public StartPaymentService(BoletoParser parser, AccountDirectory accounts, SagaOrchestratorService orchestrator,
      SagaRepository sagas) {
    this.parser = parser;
    this.accounts = accounts;
    this.orchestrator = orchestrator;
    this.sagas = sagas;
  }

  /**
   * @throws com.boletopay.payment.domain.boleto.InvalidBoletoException when the
   *                                                                    code does
   *                                                                    not parse
   * @throws PaymentRejectedException                                   AMOUNT_NOT_MONETARY,
   *                                                                    ZERO_AMOUNT,
   *                                                                    UNKNOWN_ACCOUNT
   *                                                                    or
   *                                                                    IDEMPOTENCY_KEY_REUSED
   */
  @Override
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
