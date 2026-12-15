package com.boletopay.balance.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.shared.messaging.SagaMessage.CaptureReservation;
import com.boletopay.shared.messaging.SagaMessage.ReleaseReservation;
import com.boletopay.shared.messaging.SagaMessage.ReserveBalance;
import com.boletopay.support.IntegrationTest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class BalanceIT extends IntegrationTest {

    @Autowired com.boletopay.balance.application.port.in.ReserveBalanceUseCase reserveBalance;
    @Autowired com.boletopay.balance.application.port.in.CaptureReservationUseCase captureReservation;
    @Autowired com.boletopay.balance.application.port.in.ReleaseReservationUseCase releaseReservation;
    @Autowired JdbcTemplate jdbc;

    private String status(UUID sagaId) {
        return jdbc.queryForObject("SELECT status FROM reservation WHERE saga_id = ?", String.class, sagaId);
    }

    private int emitted(UUID sagaId, String type) {
        return jdbc.queryForObject("SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = ?",
                Integer.class, sagaId, type);
    }

    @Test
    void duplicateReserveHoldsFundsOnce() {
        String acc = newAccount(100_000);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        assertThat(balanceOf(acc)).isEqualTo(85_000);
        assertThat(status(id)).isEqualTo("HELD");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM reservation WHERE saga_id = ?", Integer.class, id))
                .isEqualTo(1);
        assertThat(emitted(id, "BalanceReserved")).isEqualTo(2);
    }

    @Test
    void captureTwiceIsNoOp() {
        String acc = newAccount(100_000);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        captureReservation.capture(new CaptureReservation(id));
        captureReservation.capture(new CaptureReservation(id));
        assertThat(status(id)).isEqualTo("CAPTURED");
        assertThat(balanceOf(acc)).isEqualTo(85_000);
        assertThat(emitted(id, "ReservationCaptured")).isEqualTo(1);
    }

    @Test
    void releaseTwiceCreditsOnce() {
        String acc = newAccount(100_000);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        releaseReservation.release(new ReleaseReservation(id));
        releaseReservation.release(new ReleaseReservation(id));
        assertThat(status(id)).isEqualTo("RELEASED");
        assertThat(balanceOf(acc)).isEqualTo(100_000);
        assertThat(emitted(id, "ReservationReleased")).isEqualTo(1);
    }

    @Test
    void capturedReservationCannotBeReleased() {
        String acc = newAccount(100_000);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        captureReservation.capture(new CaptureReservation(id));
        releaseReservation.release(new ReleaseReservation(id));
        assertThat(status(id)).isEqualTo("CAPTURED");
        assertThat(balanceOf(acc)).isEqualTo(85_000);
        assertThat(emitted(id, "ReservationReleased")).isZero();
    }

    @Test
    void releasedReservationCannotBeCaptured() {
        String acc = newAccount(100_000);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        releaseReservation.release(new ReleaseReservation(id));
        captureReservation.capture(new CaptureReservation(id));
        assertThat(status(id)).isEqualTo("RELEASED");
        assertThat(balanceOf(acc)).isEqualTo(100_000);
        assertThat(emitted(id, "ReservationCaptured")).isZero();
    }

    @Test
    void insufficientFundsEmitsEventAndRecordsDecline() {
        String acc = newAccount(100);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        assertThat(balanceOf(acc)).isEqualTo(100);
        assertThat(emitted(id, "InsufficientFunds")).isEqualTo(1);
        assertThat(status(id)).isEqualTo("DECLINED");
    }

    @Test
    void duplicateReserveAfterDeclineRepeatsDeclineEvenIfBalanceRose() {
        String acc = newAccount(100);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        jdbc.update("UPDATE account SET balance_cents = balance_cents + 100000 WHERE id = ?", acc);

        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));

        assertThat(balanceOf(acc)).isEqualTo(100_100);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM reservation WHERE saga_id = ? AND status = 'HELD'",
                Integer.class, id)).isZero();
        assertThat(emitted(id, "InsufficientFunds")).isEqualTo(2);
        assertThat(emitted(id, "BalanceReserved")).isZero();
    }

    @Test
    void declinedReservationIsNeitherCapturedNorReleased() {
        String acc = newAccount(100);
        UUID id = UUID.randomUUID();
        reserveBalance.reserve(new ReserveBalance(id, acc, 15_000));
        releaseReservation.release(new ReleaseReservation(id));
        captureReservation.capture(new CaptureReservation(id));
        assertThat(balanceOf(acc)).isEqualTo(100);
        assertThat(emitted(id, "ReservationReleased")).isZero();
        assertThat(emitted(id, "ReservationCaptured")).isZero();
    }

    @Test
    void releaseAndCaptureOfMissingReservationAreNoOps() {
        UUID id = UUID.randomUUID();
        releaseReservation.release(new ReleaseReservation(id));
        captureReservation.capture(new CaptureReservation(id));
        assertThat(emitted(id, "ReservationReleased")).isZero();
        assertThat(emitted(id, "ReservationCaptured")).isZero();
    }
}
