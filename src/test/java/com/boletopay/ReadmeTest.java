package com.boletopay;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.support.DemoBoletos;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class ReadmeTest {

    private final String readme = readReadme();

    private static String readReadme() {
        try {
            return Files.readString(Path.of("README.md"));
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    @Test
    void containsEveryDemoCode() {
        for (String code : DemoBoletos.ALL) {
            assertThat(readme).contains(code);
        }
    }

    @Test
    void documentsSettlementAssumptions() {
        assertThat(readme).contains("idempotency key").contains("query by").contains("cancel by key");
    }

    @Test
    void hasAllDiagrams() {
        assertThat(Pattern.compile("```mermaid").matcher(readme).results().count()).isEqualTo(9);
    }
}
