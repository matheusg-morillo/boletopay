package com.boletopay.shared.messaging;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.util.UUID;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = SagaMessage.ValidateBarcode.class, name = "ValidateBarcode"),
    @JsonSubTypes.Type(value = SagaMessage.ReserveBalance.class, name = "ReserveBalance"),
    @JsonSubTypes.Type(value = SagaMessage.SettlePayment.class, name = "SettlePayment"),
    @JsonSubTypes.Type(value = SagaMessage.CaptureReservation.class, name = "CaptureReservation"),
    @JsonSubTypes.Type(value = SagaMessage.ReleaseReservation.class, name = "ReleaseReservation"),
    @JsonSubTypes.Type(value = SagaMessage.BarcodeValidated.class, name = "BarcodeValidated"),
    @JsonSubTypes.Type(value = SagaMessage.BarcodeInvalid.class, name = "BarcodeInvalid"),
    @JsonSubTypes.Type(value = SagaMessage.BalanceReserved.class, name = "BalanceReserved"),
    @JsonSubTypes.Type(value = SagaMessage.InsufficientFunds.class, name = "InsufficientFunds"),
    @JsonSubTypes.Type(value = SagaMessage.SettlementConfirmed.class, name = "SettlementConfirmed"),
    @JsonSubTypes.Type(value = SagaMessage.SettlementRejected.class, name = "SettlementRejected"),
    @JsonSubTypes.Type(value = SagaMessage.SettlementOutcomeUnknown.class, name = "SettlementOutcomeUnknown"),
    @JsonSubTypes.Type(value = SagaMessage.ReservationCaptured.class, name = "ReservationCaptured"),
    @JsonSubTypes.Type(value = SagaMessage.ReservationReleased.class, name = "ReservationReleased")
})
public sealed interface SagaMessage {

    UUID sagaId();

    /** Commands (orchestrator to participants). */
    sealed interface Command extends SagaMessage {}

    /** Events (participants to orchestrator). */
    sealed interface Event extends SagaMessage {}

    record ValidateBarcode(UUID sagaId, String barcode) implements Command {}

    record ReserveBalance(UUID sagaId, String accountId, long amountCents) implements Command {}

    record SettlePayment(UUID sagaId, String settlementKey, long amountCents) implements Command {}

    record CaptureReservation(UUID sagaId) implements Command {}

    record ReleaseReservation(UUID sagaId) implements Command {}

    record BarcodeValidated(UUID sagaId) implements Event {}

    record BarcodeInvalid(UUID sagaId, String reason) implements Event {}

    record BalanceReserved(UUID sagaId) implements Event {}

    record InsufficientFunds(UUID sagaId) implements Event {}

    record SettlementConfirmed(UUID sagaId) implements Event {}

    record SettlementRejected(UUID sagaId) implements Event {}

    record SettlementOutcomeUnknown(UUID sagaId) implements Event {}

    record ReservationCaptured(UUID sagaId) implements Event {}

    record ReservationReleased(UUID sagaId) implements Event {}
}
