package com.boletopay.payment.adapter.out.balance;

import com.boletopay.balance.application.port.in.BalanceQueriesUseCase;
import com.boletopay.payment.application.port.out.AccountDirectory;
import org.springframework.stereotype.Component;

/** Answers {@link AccountDirectory} from the balance context in the same process. */
@Component
public class InProcessAccountDirectory implements AccountDirectory {

    private final BalanceQueriesUseCase balance;

    public InProcessAccountDirectory(BalanceQueriesUseCase balance) {
        this.balance = balance;
    }

    @Override
    public boolean exists(String accountId) {
        return balance.accountExists(accountId);
    }
}
