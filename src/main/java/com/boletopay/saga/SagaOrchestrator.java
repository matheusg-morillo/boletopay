package com.boletopay.saga;

import com.boletopay.api.ApiError;
import com.boletopay.api.ApiException;
import com.boletopay.boleto.ParsedBoleto;
import com.boletopay.messaging.SagaMessage;
import com.boletopay.outbox.OutboxWriter;
import com.boletopay.payment.PaymentRequest;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SagaOrchestrator {

    public record StartResult(UUID workflowId, boolean created) {}

    private final SagaRepository sagas;
    private final IdempotencyRepository idempotency;
    private final OutboxWriter outbox;
    private final SagaProperties props;
    private final Clock clock;

    public SagaOrchestrator(SagaRepository sagas, IdempotencyRepository idempotency, OutboxWriter outbox,
            SagaProperties props, Clock clock) {
        this.sagas = sagas;
        this.idempotency = idempotency;
        this.outbox = outbox;
        this.props = props;
        this.clock = clock;
    }

    @Transactional
    public StartResult start(String idempotencyKey, PaymentRequest request, ParsedBoleto boleto) {
        String hash = hash(boleto.barcode() + "|" + request.payerAccountId());
        UUID id = UUID.randomUUID();
        if (!idempotency.insertIfAbsent(idempotencyKey, hash, id)) {
            var existing = idempotency.find(idempotencyKey).orElseThrow();
            if (!existing.requestHash().equals(hash)) {
                throw new ApiException(HttpStatus.CONFLICT, ApiError.IDEMPOTENCY_KEY_REUSED);
            }
            return new StartResult(existing.sagaId(), false);
        }
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        sagas.insert(new Saga(id, SagaState.RECEIVED, null, "START", boleto.barcode(), boleto.amountCents(),
                request.payerAccountId(), null, 0, 0, null, now.plus(props.settlementWindow()), now, now));
        sagas.recordTransition(id, null, SagaState.RECEIVED, "START", now);
        outbox.append(new SagaMessage.ValidateBarcode(id, boleto.barcode()));
        return new StartResult(id, true);
    }

    private static String hash(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
