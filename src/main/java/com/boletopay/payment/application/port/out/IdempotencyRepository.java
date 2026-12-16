package com.boletopay.payment.application.port.out;

import java.util.Optional;
import java.util.UUID;

public interface IdempotencyRepository {

  record IdempotencyRecord(String key, String requestHash, UUID sagaId) {
  }

  /**
   * True when this call inserted the key. A concurrent inserter blocks on the
   * uncommitted row, then reports the conflict.
   */
  boolean insertIfAbsent(String key, String requestHash, UUID sagaId);

  Optional<IdempotencyRecord> find(String key);
}
