package com.boletopay;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.support.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaAdmin;

class ApplicationContextIT extends IntegrationTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired KafkaAdmin admin;

    @Test
    void connectsToPostgresAndKafka() throws Exception {
        assertThat(jdbc.queryForObject("select 1", Integer.class)).isEqualTo(1);
        assertThat(admin.clusterId()).isNotBlank();
    }
}
