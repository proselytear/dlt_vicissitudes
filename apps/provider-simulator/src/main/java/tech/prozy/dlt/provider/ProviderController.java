package tech.prozy.dlt.provider;

import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class ProviderController {
    private final ProviderSimulatorService service;

    public ProviderController(ProviderSimulatorService service) {
        this.service = service;
    }

    @PostMapping("/provider/payments/capture")
    public ResponseEntity<?> capture(
            @Valid @RequestBody CaptureRequest request,
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey
    ) {
        ProviderSimulatorService.ProviderDecision decision = service.capture(request, idempotencyKey);
        if (decision.body() != null) {
            return ResponseEntity.status(decision.status()).body(decision.body());
        }
        return ResponseEntity.status(decision.status())
                .header("X-Provider-Side-Effect", Boolean.toString(decision.sideEffectCommitted()))
                .body(decision.errorBody());
    }

    @PostMapping("/admin/mode/healthy")
    public Map<String, Object> healthy() {
        service.configure(ProviderMode.HEALTHY, 0);
        return Map.of("mode", ProviderMode.HEALTHY);
    }

    @PostMapping("/admin/mode/timeout-next/{count}")
    public Map<String, Object> timeout(@PathVariable int count) {
        service.configure(ProviderMode.TIMEOUT, count);
        return Map.of("mode", ProviderMode.TIMEOUT, "count", count);
    }

    @PostMapping("/admin/mode/service-unavailable-next/{count}")
    public Map<String, Object> unavailable(@PathVariable int count) {
        service.configure(ProviderMode.SERVICE_UNAVAILABLE, count);
        return Map.of("mode", ProviderMode.SERVICE_UNAVAILABLE, "count", count);
    }

    @PostMapping("/admin/mode/rate-limit-next/{count}")
    public Map<String, Object> rateLimit(@PathVariable int count) {
        service.configure(ProviderMode.RATE_LIMIT, count);
        return Map.of("mode", ProviderMode.RATE_LIMIT, "count", count);
    }

    @PostMapping("/admin/mode/capture-then-error-next/{count}")
    public Map<String, Object> captureThenError(@PathVariable int count) {
        service.configure(ProviderMode.CAPTURE_THEN_ERROR, count);
        return Map.of("mode", ProviderMode.CAPTURE_THEN_ERROR, "count", count);
    }

    @PostMapping("/admin/idempotency/enabled")
    public Map<String, Object> enableIdempotency() {
        service.idempotency(true);
        return Map.of("idempotencyEnabled", true);
    }

    @PostMapping("/admin/idempotency/disabled")
    public Map<String, Object> disableIdempotency() {
        service.idempotency(false);
        return Map.of("idempotencyEnabled", false);
    }

    @PostMapping("/admin/reset")
    public Map<String, Object> reset() {
        service.reset();
        return Map.of("reset", true);
    }

    @GetMapping("/admin/stats")
    public ProviderStats stats() {
        return service.stats();
    }

    @GetMapping("/admin/captures")
    public List<CaptureRecord> captures() {
        return service.captures();
    }
}
