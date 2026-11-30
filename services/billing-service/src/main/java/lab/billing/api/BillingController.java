package lab.billing.api;

import lab.billing.domain.BillingService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;

/** Синхронный вход: его вызывает order-service по HTTP. */
@RestController
@RequestMapping("/api")
public class BillingController {
    private final BillingService billing;

    public BillingController(BillingService billing) {
        this.billing = billing;
    }

    public record ChargeRequest(long orderId, int amount) {
    }

    /** 200 — оплачено, 402 — не хватает денег (бизнес-отказ, его не ретраят). */
    @PostMapping("/charge")
    public Map<String, Object> charge(@RequestBody ChargeRequest req) {
        BillingService.Payment payment = billing.charge(req.orderId(), req.amount(), "HTTP");
        if (!payment.completed()) {
            throw new ResponseStatusException(HttpStatus.PAYMENT_REQUIRED, payment.reason());
        }
        return Map.of("status", payment.status());
    }
}
