package com.boletopay.payment.adapter.out.persistence;

import com.boletopay.payment.application.port.out.IdempotencyRepository;
import java.time.Clock;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Repository;

@Repository
public class JpaIdempotencyRepository implements IdempotencyRepository {

    private final SpringDataIdempotencyRepository keys;
    private final Clock clock;

    JpaIdempotencyRepository(SpringDataIdempotencyRepository keys, Clock clock) {
        this.keys = keys;
        this.clock = clock;
    }

    @Override
    public boolean insertIfAbsent(String key, String requestHash, UUID sagaId) {
        return keys.insertIfAbsent(key, requestHash, sagaId, clock.instant()) == 1;
    }

    @Override
    public Optional<IdempotencyRecord> find(String key) {
        return keys.findById(key).map(IdempotencyKeyEntity::toDomain);
    }
}
