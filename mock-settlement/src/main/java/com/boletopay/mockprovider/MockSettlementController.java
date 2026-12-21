package com.boletopay.mockprovider;

import io.swagger.v3.oas.annotations.Hidden;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Hidden
@RestController
@RequestMapping("/mock-settlement/settlements")
public class MockSettlementController {

  public record SettleRequest(long amountCents) {
  }

  private final MockSettlementStore store;
  private final MockSettlementProperties props;

  public MockSettlementController(MockSettlementStore store, MockSettlementProperties props) {
    this.store = store;
    this.props = props;
  }

  @PostMapping("/{key}")
  public ResponseEntity<Void> settle(@PathVariable String key, @RequestBody SettleRequest request)
      throws InterruptedException {
    MockSettlementStore.SettleOutcome outcome = store.settle(key, request.amountCents());
    if (outcome.hang()) {
      // Simulates a slow external system; deliberately outside the (already
      // committed) transaction.
      Thread.sleep(props.hang());
    }
    return ResponseEntity.accepted().build();
  }

  @GetMapping("/{key}")
  public Map<String, String> query(@PathVariable String key) throws InterruptedException {
    String status = store.query(key);
    hangIfNoResponse();
    return Map.of("status", status);
  }

  @PostMapping("/{key}/cancel")
  public Map<String, String> cancel(@PathVariable String key) throws InterruptedException {
    String status = store.cancel(key);
    hangIfNoResponse();
    return Map.of("status", status);
  }

  private void hangIfNoResponse() throws InterruptedException {
    if (store.mode() == MockSettlementMode.NO_RESPONSE) {
      Thread.sleep(props.hang());
    }
  }
}
