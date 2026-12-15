package com.boletopay.support;

import com.boletopay.shared.adapter.out.outbox.OutboxDispatcher;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Stands in for the production OutboxPoller (disabled by {@code outbox.poller.enabled=false}) so a test can stop
 * the scheduled dispatch and drive {@link OutboxDispatcher#dispatchOnce()} by hand.
 */
public class PausableOutboxPoller {
    private final OutboxDispatcher dispatcher;
    private final AtomicBoolean paused = new AtomicBoolean(false);
    // Held for a whole scheduled cycle so pause() can wait for an in-flight one.
    private final ReentrantLock cycle = new ReentrantLock();

    public PausableOutboxPoller(OutboxDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    /** Returns only after any scheduled cycle already in flight has finished. */
    public void pause() {
        paused.set(true);
        cycle.lock();
        cycle.unlock();
    }

    public void resume() {
        paused.set(false);
    }

    @Scheduled(
            fixedDelayString =
                    "#{T(org.springframework.boot.convert.DurationStyle).detectAndParse('${outbox.poll-interval:200ms}').toMillis()}")
    void poll() {
        cycle.lock();
        try {
            if (!paused.get()) {
                dispatcher.dispatchOnce();
            }
        } catch (DataAccessException | IllegalStateException ignored) {
            // Same as production: a failed cycle is retried on the next tick.
        } finally {
            cycle.unlock();
        }
    }
}
