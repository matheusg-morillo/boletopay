package com.boletopay.shared.adapter.out.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Runs {@link OutboxDispatcher#dispatchOnce()} on a fixed delay. Tests swap it for a pausable poller. */
@Component
@ConditionalOnProperty(name = "outbox.poller.enabled", matchIfMissing = true)
class OutboxPoller {
    private static final Logger log = LoggerFactory.getLogger(OutboxPoller.class);

    private final OutboxDispatcher dispatcher;

    OutboxPoller(OutboxDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    // Spring 6.1 does not parse "200ms" in fixedDelayString, so convert with Boot's DurationStyle.
    @Scheduled(
            fixedDelayString =
                    "#{T(org.springframework.boot.convert.DurationStyle).detectAndParse('${outbox.poll-interval:200ms}').toMillis()}")
    void poll() {
        try {
            dispatcher.dispatchOnce();
        } catch (DataAccessException | IllegalStateException e) {
            log.warn("Outbox dispatch cycle failed: {}", e.toString());
        }
    }
}
