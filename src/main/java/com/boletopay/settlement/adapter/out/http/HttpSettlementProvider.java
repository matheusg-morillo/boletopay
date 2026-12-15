package com.boletopay.settlement.adapter.out.http;

import com.boletopay.settlement.application.port.out.SettlementProvider;
import com.boletopay.settlement.config.SettlementProperties;
import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;
import com.boletopay.settlement.domain.SettleResult;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import java.net.http.HttpClient;
import java.util.Map;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

@Component
public class HttpSettlementProvider implements SettlementProvider {

    private final RestClient http;

    public HttpSettlementProvider(SettlementProperties props) {
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(1)).build());
        factory.setReadTimeout(props.timeout());
        this.http = RestClient.builder()
                .baseUrl(props.baseUrl())
                .requestFactory(factory)
                .defaultStatusHandler(status -> status.is5xxServerError(), (req, res) -> {
                    throw new SettlementUnavailableException("Settlement system answered " + res.getStatusCode());
                })
                .build();
    }

    @Override
    public SettleResult settle(String key, long amountCents) {
        return SettleResult.valueOf(status(() -> http.post().uri("/settlements/{k}", key)
                .body(Map.of("amountCents", amountCents)).retrieve().body(Map.class)));
    }

    @Override
    public QueryResult query(String key) {
        return QueryResult.valueOf(status(() -> http.get().uri("/settlements/{k}", key).retrieve().body(Map.class)));
    }

    @Override
    public CancelResult cancel(String key) {
        return CancelResult.valueOf(
                status(() -> http.post().uri("/settlements/{k}/cancel", key).retrieve().body(Map.class)));
    }

    private static String status(java.util.function.Supplier<Map<?, ?>> call) {
        try {
            Map<?, ?> body = call.get();
            if (body == null || body.get("status") == null) {
                throw new SettlementUnavailableException("Settlement system answered without a status");
            }
            return String.valueOf(body.get("status"));
        } catch (ResourceAccessException e) {
            throw new SettlementUnavailableException("Settlement system unreachable or timed out", e);
        }
    }
}
