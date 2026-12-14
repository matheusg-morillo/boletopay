package com.boletopay.shared.infrastructure.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.messaging.Topics;
import com.boletopay.shared.messaging.SagaMessage.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.Test;

class MessageCodecTest {
    private static final UUID ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private final MessageCodec codec = new MessageCodec(new ObjectMapper());

    static Stream<SagaMessage> allMessages() {
        return Stream.of(
                new ValidateBarcode(ID, "123"),
                new ReserveBalance(ID, "ACC-001", 10),
                new SettlePayment(ID, "stl-x", 10),
                new CaptureReservation(ID),
                new ReleaseReservation(ID),
                new BarcodeValidated(ID),
                new BarcodeInvalid(ID, "bad"),
                new BalanceReserved(ID),
                new InsufficientFunds(ID),
                new SettlementConfirmed(ID),
                new SettlementRejected(ID),
                new SettlementOutcomeUnknown(ID),
                new ReservationCaptured(ID),
                new ReservationReleased(ID));
    }

    @ParameterizedTest
    @MethodSource("allMessages")
    void roundTrips(SagaMessage m) {
        assertThat(codec.decode(codec.encode(m))).isEqualTo(m);
    }

    @Test
    void topicRouting() {
        assertThat(Topics.of(new SettlePayment(ID, "stl-x", 1))).isEqualTo("settlement.commands");
        assertThat(Topics.of(new ReserveBalance(ID, "ACC-001", 1))).isEqualTo("payment.commands");
        assertThat(Topics.of(new BalanceReserved(ID))).isEqualTo("payment.events");
    }
}
