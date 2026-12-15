package com.boletopay.payment.adapter.out.beneficiario;

import com.boletopay.payment.application.port.out.BeneficiarioRegistry;
import com.boletopay.payment.domain.boleto.Beneficiario;
import com.boletopay.payment.domain.boleto.ParsedBoleto;
import org.springframework.stereotype.Component;

/** Deterministic fake: there is no real beneficiary lookup behind a barcode. */
@Component
public class MockBeneficiarioRegistry implements BeneficiarioRegistry {

    @Override
    public Beneficiario resolve(ParsedBoleto boleto) {
        String code = boleto.bankCode() != null ? boleto.bankCode() : boleto.segment();
        return new Beneficiario("Beneficiário Demo " + code, fakeCnpj(code));
    }

    private static String fakeCnpj(String code) {
        String digits = code.replaceAll("\\D", "");
        String padded = ("0".repeat(8) + digits);
        return padded.substring(padded.length() - 8) + "000199";
    }
}
