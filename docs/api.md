# API

[Back to the README](../README.md)

Swagger UI: http://localhost:8080/swagger-ui/index.html

## Demo boletos

The boleto does not choose the outcome of the settlement: the [mode of the mock](mocks.md#settlement-service) does, so the same boleto serves every scenario.

These boletos are demo data generated for this project (bank 341, due 2030-12-31, see [boleto-validation.md](boleto-validation.md#verification-sources) for the real-sample fixtures used to verify the validator). The `payerAccountId` is `ACC-001` below.

| Name | Code | Amount | Notes |
|---|---|---|---|
| `HAPPY_150_00` | `34190000090000000000000000000000931380000015000` | R$ 150.00 | Bank título |
| `ARRECADACAO_89_90` | `886700000005899000000005000000000000000000000000` | R$ 89.90 | Arrecadação. Inquiry returns `dueDate.source = NOT_AVAILABLE` |

Insufficient funds is triggered by amount against the seeded balance (`HAPPY_150_00` from `ACC-002`).

## Inquiry

```bash
curl -s "http://localhost:8080/api/v1/boletos?code=34190000090000000000000000000000931380000015000"
```

```json
{
  "normalizedBarcode": "****0000",
  "type": "BANK_TITULO",
  "valid": true,
  "amount": { "value": "150.00", "currency": "BRL", "source": "COMPUTED" },
  "dueDate": { "value": "2030-12-31", "source": "COMPUTED" },
  "beneficiario": { "name": "Benefici\u00e1rio Demo 341", "document": "****0199", "source": "MOCKED" }
}
```

The `code` parameter accepts the 44-digit barcode or the 47/48-digit linha digitável, with or without spaces, dots and hyphens. The response never contains the full barcode.

## Payment

The `Idempotency-Key` header is required.

```bash
curl -s -X POST http://localhost:8080/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $(cat /proc/sys/kernel/random/uuid)" \
  -d '{"code":"34190000090000000000000000000000931380000015000","payerAccountId":"ACC-001"}'
```

```json
{ "workflowId": "d13dd786-a0d0-40cf-a3d8-f56595392c57", "status": "RECEIVED" }
```

`202` on creation. A replay with the same key and body returns `200` with the original `workflowId` and its current status. The same key with a different body returns `409`. `payerAccountId` must be 1 to 64 letters, digits or hyphens (`ACC-001`), otherwise the request answers `400` `INVALID_REQUEST_BODY`. With balance unreachable it answers `503` `BALANCE_UNAVAILABLE` and stores nothing.

## Status

```bash
curl -s "http://localhost:8080/api/v1/payments/status?workflowId=d13dd786-a0d0-40cf-a3d8-f56595392c57"
```

The response has these fields: `workflowId`, `status` (saga state), `step` (the last trigger applied), `reason` (set on `REJECTED`), `reservation` (`HELD`, `CAPTURED`, `RELEASED`, `null`, or `UNKNOWN` when balance is unreachable), `attempts` (inconclusive follow-up attempts, such as an unreachable settlement), `resendCount`, `deadline` (the give-up deadline) and `history` (each transition with `from`, `to`, `trigger` and `at`). `RESERVED_BALANCE` is a state the saga rests in until settlement accepts the request, so it shows in `history` and in `status` for a moment on every payment.

Poll the status of a `LOSE_RESPONSE` payment every second to watch it sit in `RESERVED_BALANCE`, then go to `SETTLEMENT_UNKNOWN` (`step: SETTLEMENT_OUTCOME_UNKNOWN`) when the participant gives up on the `POST`, then to `DONE` when the first query finds it `SETTLED`. A default payment goes `RESERVED_BALANCE`, `SETTLEMENT_SENT`, `DONE`.

## Errors

Malformed input is rejected with HTTP 422 and a Problem Details body (`application/problem+json`) whose `reason` property is one of the codes below. Reason codes are enumerated, never free text.

| `BoletoReason` | HTTP | Raised when |
|---|---|---|
| `NON_NUMERIC` | 422 | Characters other than digits remain after stripping spaces, dots and hyphens |
| `INVALID_LENGTH` | 422 | Length is not 44, 47 or 48, or does not match the family (48 digits not starting with `8`, 47 digits starting with `8`) |
| `INVALID_DV_FIELD_1`, `INVALID_DV_FIELD_2`, `INVALID_DV_FIELD_3` | 422 | Modulo 10 DV of field 1, 2 or 3 of a 47-digit linha is wrong |
| `UNSUPPORTED_CURRENCY` | 422 | Bank título currency code (position 4) is not `9` |
| `INVALID_DV_GENERAL` | 422 | General DV is wrong (either family) |
| `INVALID_VALUE_IDENTIFIER` | 422 | Arrecadação third digit is not 6, 7, 8 or 9 |
| `INVALID_DV_BLOCK_1` to `INVALID_DV_BLOCK_4` | 422 | DV of block 1 to 4 of a 48-digit arrecadação linha is wrong |

Payment issuance and the other endpoints can additionally return these errors (`ApiError`), with the same Problem Details shape:

| `ApiError` | HTTP | Raised when |
|---|---|---|
| `MISSING_IDEMPOTENCY_KEY` | 400 | `POST /payments` without a non-blank `Idempotency-Key` |
| `IDEMPOTENCY_KEY_REUSED` | 409 | Same key with a different request body |
| `UNKNOWN_ACCOUNT` | 422 | `payerAccountId` does not exist |
| `BALANCE_UNAVAILABLE` | 503 | Balance service unreachable, timed out or failing. Nothing is stored, so the same request can be sent again. |
| `ZERO_AMOUNT` | 422 | Valid boleto with amount zero |
| `AMOUNT_NOT_MONETARY` | 422 | Arrecadação with third digit 7 or 9 (reference quantity). Inquiry still returns it, with the amount marked `NOT_AVAILABLE`. |
| `WORKFLOW_NOT_FOUND` | 404 | `GET /payments/status` for an id with no saga |
| `INVALID_WORKFLOW_ID` | 400 | `workflowId` is not a UUID |
| `MISSING_PARAMETER` | 400 | A required query parameter is missing (for example `code`) |
| `MISSING_HEADER` | 400 | A required header other than the idempotency key is missing |
| `INVALID_REQUEST_BODY` | 400 | Body is missing, unreadable or has a blank field, or `payerAccountId` is not 1 to 64 letters, digits or hyphens |
| `INVALID_REQUEST` | 400 (or the framework's 4xx) | Any other malformed request, for example a parameter of the wrong type |
| `NOT_FOUND` | 404 | No endpoint at that path |
| `METHOD_NOT_ALLOWED` | 405 | HTTP method not supported by the endpoint. The `Allow` header lists the supported ones. |
| `NOT_ACCEPTABLE` | 406 | The `Accept` header asks for a representation the endpoint cannot produce |
| `UNSUPPORTED_MEDIA_TYPE` | 415 | Request body with a `Content-Type` the endpoint does not accept |
| `INTERNAL_ERROR` | 500 | Unexpected server error. The body carries no exception message or stack trace; the details go to the log. |

A saga can also end `REJECTED` with one of these reasons: `INVALID_BARCODE`, `VALIDATION_ABANDONED`, `INSUFFICIENT_FUNDS`, `SETTLEMENT_REJECTED`, `SETTLEMENT_ABANDONED`.
