package com.boletopay.shared.application;

import com.boletopay.shared.messaging.SagaMessage;
import java.util.UUID;

/** Port for publishing saga messages; implementations join the caller's transaction. */
public interface EventPublisher {

    void append(SagaMessage message);

    boolean hasUnsent(UUID sagaId, String messageType);
}
