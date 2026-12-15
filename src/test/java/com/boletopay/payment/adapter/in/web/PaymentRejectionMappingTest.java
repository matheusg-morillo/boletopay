package com.boletopay.payment.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.payment.application.port.in.PaymentRejectedException;
import com.boletopay.payment.application.port.in.PaymentRejection;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;

class PaymentRejectionMappingTest {

    /** Status each rejection had as an ApiException before the application layer stopped knowing HTTP. */
    private static final Map<PaymentRejection, HttpStatus> ORIGINAL = Map.of(
            PaymentRejection.IDEMPOTENCY_KEY_REUSED, HttpStatus.CONFLICT,
            PaymentRejection.AMOUNT_NOT_MONETARY, HttpStatus.UNPROCESSABLE_ENTITY,
            PaymentRejection.ZERO_AMOUNT, HttpStatus.UNPROCESSABLE_ENTITY,
            PaymentRejection.UNKNOWN_ACCOUNT, HttpStatus.UNPROCESSABLE_ENTITY,
            PaymentRejection.WORKFLOW_NOT_FOUND, HttpStatus.NOT_FOUND);

    private final ApiExceptionHandler handler = new ApiExceptionHandler();

    @Test
    void everyRejectionMapsToTheOriginalStatusAndReason() {
        for (PaymentRejection rejection : PaymentRejection.values()) {
            assertThat(ORIGINAL).as("expected mapping for %s", rejection).containsKey(rejection);
            ProblemDetail pd = handler.rejected(new PaymentRejectedException(rejection));
            assertThat(pd.getStatus()).as("status of %s", rejection).isEqualTo(ORIGINAL.get(rejection).value());
            assertThat(pd.getProperties()).as("reason of %s", rejection).containsEntry("reason", rejection.name());
            assertThat(pd.getDetail()).isEqualTo(rejection.name());
            assertThat(pd.getTitle()).isEqualTo(ORIGINAL.get(rejection).getReasonPhrase());
        }
    }
}
