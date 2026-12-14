package com.boletopay.payment;

import com.boletopay.api.ApiError;
import com.boletopay.api.ApiException;
import com.boletopay.boleto.BoletoParser;
import com.boletopay.boleto.ParsedBoleto;
import com.boletopay.ledger.AccountRepository;
import com.boletopay.ledger.ReservationRepository;
import com.boletopay.saga.Saga;
import com.boletopay.saga.SagaOrchestrator;
import com.boletopay.saga.SagaRepository;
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

    private final BoletoParser parser;
    private final AccountRepository accounts;
    private final SagaOrchestrator orchestrator;
    private final SagaRepository sagas;
    private final ReservationRepository reservations;

    public PaymentController(BoletoParser parser, AccountRepository accounts, SagaOrchestrator orchestrator,
            SagaRepository sagas, ReservationRepository reservations) {
        this.parser = parser;
        this.accounts = accounts;
        this.orchestrator = orchestrator;
        this.sagas = sagas;
        this.reservations = reservations;
    }

    @PostMapping
    @Operation(summary = "Issue a payment",
            description = "Starts a payment saga. Idempotent on the Idempotency-Key header: 202 when created, "
                    + "200 with the original workflow on replay, 409 when the key is reused with a different body.")
    public ResponseEntity<PaymentAccepted> pay(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody PaymentRequest request) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new ApiException(HttpStatus.BAD_REQUEST, ApiError.MISSING_IDEMPOTENCY_KEY);
        }
        ParsedBoleto boleto = parser.parse(request.code());
        if (!boleto.amountIsMonetary()) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, ApiError.AMOUNT_NOT_MONETARY);
        }
        if (boleto.amountCents() == null || boleto.amountCents() <= 0) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, ApiError.ZERO_AMOUNT);
        }
        if (!accounts.exists(request.payerAccountId())) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, ApiError.UNKNOWN_ACCOUNT);
        }
        var result = orchestrator.start(idempotencyKey, request, boleto);
        if (result.created()) {
            return ResponseEntity.accepted().body(new PaymentAccepted(result.workflowId(), "RECEIVED"));
        }
        String state = sagas.findById(result.workflowId()).orElseThrow().state().name();
        return ResponseEntity.ok(new PaymentAccepted(result.workflowId(), state));
    }

    @GetMapping("/status")
    @Operation(summary = "Payment workflow status", description = "Current state, reservation, deadline and transition history.")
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
        Saga s = sagas.findById(id).orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, ApiError.WORKFLOW_NOT_FOUND));
        // A DECLINED row is the balance participant's dedupe record: no funds were ever held, so no reservation.
        String reservation = reservations.findBySagaId(id).map(ReservationRepository.Reservation::status)
                .filter(st -> !ReservationRepository.DECLINED.equals(st)).orElse(null);
        return new PaymentStatusResponse(s.id(), s.state().name(), s.lastTrigger(), s.reason(), reservation,
                s.attempts(), s.resendCount(), s.deadlineAt(), sagas.history(id));
    }
}
