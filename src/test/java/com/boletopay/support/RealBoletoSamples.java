package com.boletopay.support;

import java.time.LocalDate;
import java.util.List;

/**
 * Boletos taken from published sources. Nothing here is self-generated.
 * Linhas are kept as published (formatting included); tests strip non-digits.
 * amountCents and dueDate are null when the source does not state them.
 */
public final class RealBoletoSamples {

    public record Sample(String linha, Long amountCents, LocalDate dueDate, String source) {}

    public static final List<Sample> BANK_TITULO = List.of(
            // source: https://download.itau.com.br/bankline/cobranca_cnab240.pdf (Itau, Cobranca FEBRABAN 240,
            // Anexo 2/3 worked example; same example in layout_cobranca_400bytes_cnab_itau.pdf).
            // Stated: valor 123,45, vencimento 01/05/2002 (fator 1667).
            new Sample("34191.10121 34567.880058 71234.570001 6 16670000012345",
                    12345L, LocalDate.of(2002, 5, 1),
                    "https://download.itau.com.br/bankline/cobranca_cnab240.pdf"),
            // source: https://www.caixa.gov.br/Downloads/cobranca-caixa/ESP_COD_BARRAS_SIGCB_COBRANCA_CAIXA.pdf
            // (Caixa, SIGCB barcode spec, 5.1 and "Exemplo de composicao da linha digitavel").
            // Stated: valor 321,12, fator 3242 = 23/08/2006.
            new Sample("10490.05505 77222.133348 77777.777713 4 32420000032112",
                    32112L, LocalDate.of(2006, 8, 23),
                    "https://www.caixa.gov.br/Downloads/cobranca-caixa/ESP_COD_BARRAS_SIGCB_COBRANCA_CAIXA.pdf"),
            // source: https://developers.celcoin.com.br/docs/pagamento-de-contas-1 (billpayments request example).
            // Celcoin is a payments provider, not the bank (033, Santander); the docs state valor 202.71 and
            // dueDate 2022-02-20 (fator 8902, base 1997-10-07).
            new Sample("03399853012970000135607559001016189020000020271",
                    20271L, LocalDate.of(2022, 2, 20),
                    "https://developers.celcoin.com.br/docs/pagamento-de-contas-1"));

    // Arrecadacao with 3rd digit 6 (modulo 10). Arrecadacao has no due date in the linha.
    public static final List<Sample> ARRECADACAO_MOD10 = List.of(
            // source: https://dev.efipay.com.br/en/docs/api-pagamento-de-contas/pagamentos/ (Efi Bank docs,
            // "tributo" detail example). Stated: valor original/final 4700 (cents), vencimento contraApresentacao.
            new Sample("846200000004470000113220292826006077729363538004",
                    4700L, null,
                    "https://dev.efipay.com.br/en/docs/api-pagamento-de-contas/pagamentos/"));

    // Arrecadacao with 3rd digit 8 (modulo 11): no published full linha was found (FEBRABAN layout, Tesouro GRU
    // spec, Efi, Celcoin and Asaas docs were checked). Covered instead by the FEBRABAN worked calculation below.
    public static final List<Sample> ARRECADACAO_MOD11 = List.of();

    public static final List<String> BANK_TITULO_LINHAS = linhas(BANK_TITULO);
    public static final List<String> ARRECADACAO_MOD10_LINHAS = linhas(ARRECADACAO_MOD10);
    public static final List<String> ARRECADACAO_MOD11_LINHAS = linhas(ARRECADACAO_MOD11);

    // source: FEBRABAN "Layout Padrao de Arrecadacao/Recebimento com Utilizacao do Codigo de Barras", versao 7
    // (01/03/2023), section 10 "Formula de calculo do digito verificador geral - Modulo 11", EXEMPLO 1 (p. 17):
    // the 43 positions (without the DAC) sum to 705, 705 mod 11 = 1, so the DAC is 0.
    // https://cmsarquivos.febraban.org.br/Arquivos/documentos/PDF/Layout%20-%20C%C3%B3digo%20de%20Barras%20-%20Vers%C3%A3o%207%20-%2001_03_2023_mn.pdf
    public static final String FEBRABAN_MOD11_WORKED_DIGITS = "8220000215048200974123220154098290108605940";
    public static final int FEBRABAN_MOD11_WORKED_DV = 0;

    private RealBoletoSamples() {}

    private static List<String> linhas(List<Sample> samples) {
        return samples.stream().map(Sample::linha).toList();
    }
}
