package com.boletopay.shared.domain;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class MaskingTest {
    @Test void keepsLastFour() {
        assertThat(Masking.barcode("34191790010104351004791020150008291070026000")).isEqualTo("****6000");
    }

    @Test void shortOrNullIsFullyMasked() {
        assertThat(Masking.barcode("12")).isEqualTo("****");
        assertThat(Masking.barcode(null)).isEqualTo("****");
    }
}
