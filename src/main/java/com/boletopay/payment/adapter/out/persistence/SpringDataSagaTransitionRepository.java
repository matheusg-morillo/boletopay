package com.boletopay.payment.adapter.out.persistence;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

interface SpringDataSagaTransitionRepository extends JpaRepository<SagaTransitionEntity, Long> {

    List<SagaTransitionEntity> findBySagaIdOrderByIdAsc(UUID sagaId);
}
