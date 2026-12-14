package com.boletopay.payment.infrastructure.adapter;

import com.boletopay.balance.application.BalanceQueries;
import com.boletopay.payment.application.port.AccountDirectory;
import org.springframework.stereotype.Component;

/** Answers {@link AccountDirectory} from the balance context in the same process. */
@Component
public class InProcessAccountDirectory implements AccountDirectory {

    private final BalanceQueries balance;

    public InProcessAccountDirectory(BalanceQueries balance) {
        this.balance = balance;
    }

    @Override
    public boolean exists(String accountId) {
        return balance.accountExists(accountId);
    }
}
