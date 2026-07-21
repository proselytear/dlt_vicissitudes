package tech.prozy.dlt.payment;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/payments")
public class PaymentStateController {
    private final PaymentRepository repository;
    private final DemoProperties properties;

    public PaymentStateController(PaymentRepository repository, DemoProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        Map<String, Object> database = repository.state();
        return Map.of("demoStage", properties.stage(), "retryMode", properties.retryMode(), "database", database);
    }
}
