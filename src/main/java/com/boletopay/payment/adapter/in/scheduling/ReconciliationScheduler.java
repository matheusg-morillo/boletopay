package com.boletopay.payment.adapter.in.scheduling;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.config.ReconciliationProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ReconciliationScheduler {

    private final ReconcileSettlementsUseCase reconcile;
    private final ReconciliationProperties props;

    public ReconciliationScheduler(ReconcileSettlementsUseCase reconcile, ReconciliationProperties props) {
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
