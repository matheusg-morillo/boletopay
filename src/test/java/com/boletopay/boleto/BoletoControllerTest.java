package com.boletopay.boleto;

import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.boletopay.api.ApiExceptionHandler;
import com.boletopay.config.ClockConfig;
import com.boletopay.support.BoletoTestFactory;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.RealBoletoSamples;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(BoletoController.class)
@Import({BoletoControllerTest.HeaderProbeController.class, BoletoParser.class, MockBeneficiarioRegistry.class, ApiExceptionHandler.class, ClockConfig.class})
class BoletoControllerTest {

    @Autowired MockMvc mvc;

    @Test void bankTituloShowsComputedAndMockedProvenance() throws Exception {
        mvc.perform(get("/api/v1/boletos").param("code", RealBoletoSamples.BANK_TITULO.get(0).linha()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.type").value("BANK_TITULO"))
                .andExpect(jsonPath("$.valid").value(true))
                .andExpect(jsonPath("$.normalizedBarcode").value(startsWith("****")))
                .andExpect(jsonPath("$.amount.value").value("123.45"))
                .andExpect(jsonPath("$.amount.currency").value("BRL"))
                .andExpect(jsonPath("$.amount.source").value("COMPUTED"))
                .andExpect(jsonPath("$.amount.reason").doesNotExist())
                .andExpect(jsonPath("$.dueDate.source").value("COMPUTED"))
                .andExpect(jsonPath("$.beneficiario.name").value("Beneficiário Demo 341"))
                .andExpect(jsonPath("$.beneficiario.document").value(startsWith("****")))
                .andExpect(jsonPath("$.beneficiario.source").value("MOCKED"));
    }

    @Test void bankTituloWithFactorZeroHasNoDueDate() throws Exception {
        mvc.perform(get("/api/v1/boletos").param("code", BoletoTestFactory.bankTituloLinha("341", 0, 10000)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dueDate.value").value((Object) null))
                .andExpect(jsonPath("$.dueDate.source").value("NOT_AVAILABLE"))
                .andExpect(jsonPath("$.dueDate.reason").isNotEmpty());
    }

    @Test void arrecadacaoDueDateIsNotAvailableWithReason() throws Exception {
        mvc.perform(get("/api/v1/boletos").param("code", DemoBoletos.ARRECADACAO_89_90))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.type").value("ARRECADACAO"))
                .andExpect(jsonPath("$.amount.value").value("89.90"))
                .andExpect(jsonPath("$.amount.source").value("COMPUTED"))
                .andExpect(jsonPath("$.dueDate.value").value((Object) null))
                .andExpect(jsonPath("$.dueDate.source").value("NOT_AVAILABLE"))
                .andExpect(jsonPath("$.dueDate.reason").value("Arrecadação barcodes do not encode a due date"))
                .andExpect(jsonPath("$.beneficiario.source").value("MOCKED"));
    }

    @Test void referenceQuantityAmountIsNotAvailable() throws Exception {
        mvc.perform(get("/api/v1/boletos").param("code", BoletoTestFactory.arrecadacaoLinha('1', '7', 1000)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.amount.value").value((Object) null))
                .andExpect(jsonPath("$.amount.source").value("NOT_AVAILABLE"))
                .andExpect(jsonPath("$.amount.reason").isNotEmpty());
    }

    @Test void responseNeverExposesFullBarcode() throws Exception {
        String linha = DemoBoletos.HAPPY_150_00;
        mvc.perform(get("/api/v1/boletos").param("code", linha))
                .andExpect(status().isOk())
                .andExpect(content().string(not(containsString(linha))));
    }

    @Test void invalidDvReturns422WithReason() throws Exception {
        String linha = RealBoletoSamples.BANK_TITULO.get(0).linha().replaceAll("\\D", "");
        // field 4 (general DV) sits at index 32
        char dv = linha.charAt(32);
        String bad = linha.substring(0, 32) + (dv == '1' ? '2' : '1') + linha.substring(33);
        mvc.perform(get("/api/v1/boletos").param("code", bad))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.status").value(422))
                .andExpect(jsonPath("$.reason").value("INVALID_DV_GENERAL"));
    }

    @Test void missingCodeReturns400() throws Exception {
        mvc.perform(get("/api/v1/boletos"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.reason").value("MISSING_PARAMETER"));
    }

    @Test void missingRequiredHeaderReturns400() throws Exception {
        mvc.perform(get("/test/header"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.reason").value("MISSING_HEADER"));
    }

    @org.springframework.web.bind.annotation.RestController
    static class HeaderProbeController {
        @org.springframework.web.bind.annotation.GetMapping("/test/header")
        String probe(@org.springframework.web.bind.annotation.RequestHeader("X-Probe") String h) {
            return h;
        }
    }
}
