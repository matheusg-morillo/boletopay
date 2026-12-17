package com.boletopay.payment.adapter.in.web;

import com.boletopay.payment.adapter.in.web.dto.PaymentAccepted;
import com.boletopay.payment.adapter.in.web.dto.PaymentRequest;
import com.boletopay.payment.adapter.in.web.dto.PaymentStatusResponse;
import com.boletopay.payment.application.port.in.GetPaymentStatusUseCase;
import com.boletopay.payment.application.port.in.StartPaymentCommand;
import com.boletopay.payment.application.port.in.StartPaymentUseCase;
import com.boletopay.payment.domain.saga.Saga;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

  private final StartPaymentUseCase startPayment;
  private final GetPaymentStatusUseCase getPaymentStatus;

  public PaymentController(StartPaymentUseCase startPayment, GetPaymentStatusUseCase getPaymentStatus) {
    this.startPayment = startPayment;
    this.getPaymentStatus = getPaymentStatus;
  }

  @PostMapping
  @Operation(summary = "Issue a payment", description = "Starts a payment saga. Idempotent on the Idempotency-Key header: 202 when created, "
      + "200 with the original workflow on replay, 409 when the key is reused with a different body, "
      + "400 for a missing key or an invalid body, 422 for an invalid boleto or unknown account, "
      + "503 BALANCE_UNAVAILABLE when the balance service is unreachable (nothing is stored).")
  public ResponseEntity<PaymentAccepted> pay(
      @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
      @Valid @RequestBody PaymentRequest request) {
    if (idempotencyKey == null || idempotencyKey.isBlank()) {
      throw new ApiException(HttpStatus.BAD_REQUEST, ApiError.MISSING_IDEMPOTENCY_KEY);
    }
    var result = startPayment.start(new StartPaymentCommand(idempotencyKey, request.code(), request.payerAccountId()));
    PaymentAccepted body = new PaymentAccepted(result.workflowId(), result.state());
    return result.created() ? ResponseEntity.accepted().body(body) : ResponseEntity.ok(body);
  }

  @GetMapping("/status")
  @Operation(summary = "Payment workflow status", description = "Current state, reservation, deadline and transition history. "
      + "The reservation is UNKNOWN when the balance service is unreachable.")
  public PaymentStatusResponse status(@RequestParam String workflowId) {
    UUID id;
    try {
      id = UUID.fromString(workflowId);
      if (!id.toString().equalsIgnoreCase(workflowId)) {
        throw new IllegalArgumentException(workflowId);
      }
    } catch (IllegalArgumentException e) {
      throw new ApiException(HttpStatus.BAD_REQUEST, ApiError.INVALID_WORKFLOW_ID);
    }
    var status = getPaymentStatus.status(id);
    Saga s = status.saga();
    return new PaymentStatusResponse(s.id(), s.state().name(), s.lastTrigger(), s.reason(), status.reservation(),
        s.attempts(), s.resendCount(), s.deadlineAt(), status.history());
  }
}
