package com.boletopay.mockprovider;

import io.swagger.v3.oas.annotations.Operation;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Demo control. Not part of the settlement contract: no other service calls it. */
@RestController
@RequestMapping("/mock-settlement/mode")
public class MockSettlementModeController {

  private final MockSettlementStore store;

  public MockSettlementModeController(MockSettlementStore store) {
    this.store = store;
  }

  @GetMapping
  @Operation(summary = "Current mode")
  public Map<String, MockSettlementMode> get() {
    return Map.of("mode", store.mode());
  }

  @PutMapping
  @Operation(summary = "Choose how settlement behaves", description = "Applies to every payment settled from now on, "
      + "until changed or until the service restarts (back to SETTLE). "
      + "SETTLE: accepted, then SETTLED. "
      + "REJECT: accepted, then REJECTED (confirmed failure, the reservation is released). "
      + "LOSE_RESPONSE: processed and SETTLED, but the client times out before the answer. "
      + "NO_RESPONSE: processed and SETTLED, but every call times out, queries included, so the saga cannot find out.")
  public Map<String, MockSettlementMode> set(@RequestParam MockSettlementMode mode) {
    store.mode(mode);
    return get();
  }
}
