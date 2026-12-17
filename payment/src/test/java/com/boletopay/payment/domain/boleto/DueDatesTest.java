package com.boletopay.payment.domain.boleto;

import java.time.LocalDate;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DueDatesTest {
  @Test
  void factor1000AfterRolloverIs2025_02_22() {
    assertThat(DueDates.fromFactor(1000, LocalDate.of(2025, 3, 1))).contains(LocalDate.of(2025, 2, 22));
  }

  @Test
  void factor9999BeforeRolloverIs2025_02_21() {
    assertThat(DueDates.fromFactor(9999, LocalDate.of(2025, 2, 1))).contains(LocalDate.of(2025, 2, 21));
  }

  @Test
  void factor1000In2001IsJuly2000() {
    assertThat(DueDates.fromFactor(1000, LocalDate.of(2001, 1, 1))).contains(LocalDate.of(2000, 7, 3));
  }

  @Test
  void factor0HasNoDueDate() {
    assertThat(DueDates.fromFactor(0, LocalDate.of(2026, 1, 1))).isEmpty();
  }
}
