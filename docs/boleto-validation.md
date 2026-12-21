# Boleto validation

[Back to the README](../README.md)

## Summary

Input is normalised (spaces, dots and hyphens stripped, non-digits rejected, length must be 44, 47 or 48). A first digit of `8` means arrecadação, which must be 44 or 48 digits; anything else is a bank título, which must be 44 or 47 digits.

**Bank título (47-digit linha digitável or 44-digit barcode).** The three fields of the linha carry modulo 10 digits. The general DV at barcode position 5 is modulo 11 over the other 43 positions, with remainders 0, 1 and 10 giving DV 1. Position 4 must be `9` (BRL). Amount is positions 10 to 19 in centavos. Due date is the factor in positions 6 to 9 added to a base date. The factor restarted on 2025-02-22 (factor 1000), so two bases are candidates, 1997-10-07 and 2022-05-29, and `DueDates` picks the date closer to today. Factor `0` means no due date.

**Arrecadação (48-digit linha digitável or 44-digit barcode).** The third digit selects the algorithm for the block DVs and the general DV at position 4: `6` and `7` use modulo 10, `8` and `9` use modulo 11 (remainders 0 and 1 give DV 0, remainder 10 gives DV 1). `6` and `8` mean the value field is an effective amount, `7` and `9` mean a reference quantity. Any other value is rejected. No due date is extracted, and the inquiry says so with `source: NOT_AVAILABLE` and a reason instead of inventing one.

## Verification sources

The modulo 11 remainder conventions and the date-factor rollover are the two places where correct-looking implementations are most often subtly wrong, so the validator was checked against published documents, and the unit tests are seeded with samples taken from them (`RealBoletoSamples`) rather than with self-generated fixtures.

- FEBRABAN arrecadação layout, version 7: [PDF](https://cmsarquivos.febraban.org.br/Arquivos/documentos/PDF/Layout%20-%20C%C3%B3digo%20de%20Barras%20-%20Vers%C3%A3o%207%20-%2001_03_2023_mn.pdf). Modulo 10 (weights 2 and 1 from the right, DAC is 10 minus the remainder, remainder 0 gives 0), modulo 11 (weights 2 to 9 from the right, remainders 0 and 1 give 0, remainder 10 gives 1), DAC over 43 positions at barcode position 4, third digit 6 or 7 for modulo 10 and 8 or 9 for modulo 11, linha as groups of 11 digits plus a DV, and the worked modulo 11 example (sum 705, remainder 1, DAC 0).
- Itaú CNAB 240 layout: [PDF](https://download.itau.com.br/bankline/cobranca_cnab240.pdf). Bank título general DV modulo 11 over 43 digits with weights 2 to 9 and remainders 0, 1, 10 and 11 giving 1, field DVs modulo 10, factor base 1997-10-07 with 9999 on 2025-02-21, and a full sample linha (R$ 123.45, due 2002-05-01).
- Caixa SIGCB barcode spec: [PDF](https://www.caixa.gov.br/Downloads/cobranca-caixa/ESP_COD_BARRAS_SIGCB_COBRANCA_CAIXA.pdf). Modulo 11 general DV, factor rollover (2025-02-22 is factor 1000, 9999 is 2025-02-21), and a full sample linha (R$ 321.12, due 2006-08-23).
- Banco Inter CNAB 400 manual: [PDF](https://s3.sa-east-1.amazonaws.com/static.bancointer.com.br/openbanking/cnab/manual/manual.pdf). Remainders 0, 1 and 10 give DV 1, and the factor cycle restarts on 2025-02-22 at 1000.
- Celcoin developer docs: [bill payments](https://developers.celcoin.com.br/docs/pagamento-de-contas-1). A Santander (033) bank título sample with amount 202.71 and due date 2022-02-20. This is provider documentation, not the bank's own layout.
- Efí developer docs: [bill payments](https://dev.efipay.com.br/en/docs/api-pagamento-de-contas/pagamentos/). An arrecadação (tributo) sample with third digit 6 and amount 4700 centavos.
- Tesouro GRU specification: segment 5 uses a modulo 11 general DV. It has no numeric example.
- boletobancario-codigodebarras.com (third party): the only source found that states the new base date 2022-05-29. It checks out arithmetically (2022-05-29 plus 1000 days is 2025-02-22), and the first-party documents above agree on the rollover date.

**Limits of this verification.** No full real arrecadação linha with third digit 8 or 9 (modulo 11 family) was found in any published document. That family is therefore verified against the FEBRABAN layout's own worked DV example (`mod11Arrecadacao_matchesFebrabanWorkedExample`) plus unit tests of the remainder rules (`mod11Arrecadacao_mapsRemainders0And1To0`, `mod11Arrecadacao_mapsRemainder10To1`) and a parser test built on a generated code (`arrecadacaoWithThirdDigit8TakesTheMod11Path`). The modulo 10 arrecadação family has one real sample (Efí) and the bank título family has three (Itaú, Caixa, Santander via Celcoin). The demo boletos in [demo-data.md](demo-data.md#boletos) are generated with a test factory; they exercise the system but do not count as verification of the validator.

Rejection codes are in [api.md](api.md#errors).
