# Demo data

[Back to the README](../README.md)

## Accounts

Created by Flyway when the balance database is empty. Payments debit them, and `make clean` followed by `make up` restores the initial balances.

| `payerAccountId` | Initial balance | Use it for |
|---|---|---|
| `ACC-001` | R$ 1,000,000.00 | Every scenario |
| `ACC-002` | R$ 100.00 | `INSUFFICIENT_FUNDS`, paying the R$ 150.00 boleto |

## Boletos

Generated for this project, not real boletos. The real samples used to verify the validator are in [boleto-validation.md](boleto-validation.md#verification-sources).

| Type | Code | Amount | Due date |
|---|---|---|---|
| Bank título (bank 341) | `34190000090000000000000000000000931380000015000` | R$ 150.00 | 2030-12-31 |
| Arrecadação | `886700000005899000000005000000000000000000000000` | R$ 89.90 | None. Inquiry returns `dueDate.source = NOT_AVAILABLE` |

The same boleto can be paid any number of times, with a new `Idempotency-Key` each time. It does not choose the outcome of the settlement: the [mode of the mock](mocks.md#settlement-service) does.
