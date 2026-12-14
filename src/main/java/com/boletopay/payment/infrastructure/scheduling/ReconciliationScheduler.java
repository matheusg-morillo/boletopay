package com.boletopay.payment.infrastructure.scheduling;

import com.boletopay.payment.application.ReconcileSettlements;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ReconciliationScheduler {

    private final ReconcileSettlements reconcile;
    private final ReconciliationProperties props;

    public ReconciliationScheduler(ReconcileSettlements reconcile, ReconciliationProperties props) {
        this.reconcile = reconcile;
        this.props = props;
    }

    // Spring 6.1 does not parse "5s" in fixedDelayString, so convert with Boot's DurationStyle.
    @Scheduled(
            fixedDelayString =
                    "#{T(org.springframework.boot.convert.DurationStyle).detectAndParse('${reconciliation.interval:5s}').toMillis()}")
    void scheduled() {
        if (props.enabled()) {
            reconcile.runOnce();
        }
    }
}
