package com.boletopay.support;

import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

/** Delegates to the real publisher; throws for messages matching {@link #failWhen} and records them. */
public class FaultInjectingEventPublisher implements EventPublisher {

    public static class InjectedFailure extends RuntimeException {
        InjectedFailure(SagaMessage m) {
            super("Injected: append failed for " + m.getClass().getSimpleName());
        }
    }

    /** Null means never fail. */
    public final AtomicReference<Predicate<SagaMessage>> failWhen = new AtomicReference<>();
    public final List<SagaMessage> failed = new CopyOnWriteArrayList<>();

    private final EventPublisher delegate;

    public FaultInjectingEventPublisher(EventPublisher delegate) {
        this.delegate = delegate;
    }

    @Override
    public void append(SagaMessage message) {
        Predicate<SagaMessage> p = failWhen.get();
        if (p != null && p.test(message)) {
            failed.add(message);
            throw new InjectedFailure(message);
        }
        delegate.append(message);
    }

    @Override
    public boolean hasUnsent(UUID sagaId, String messageType) {
        return delegate.hasUnsent(sagaId, messageType);
    }

    public void reset() {
        failWhen.set(null);
        failed.clear();
    }
}
