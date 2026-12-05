package lab.order.sync;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.Map;

/** Оплата по HTTP. 402 — не хватает денег: это бизнес-отказ, а не сбой. */
@Component
class BillingClient {
    private final NeighbourHttp http;

    BillingClient(RestClient.Builder builder, @Value("${clients.billing-url}") String url) {
        this.http = new NeighbourHttp("billing", url, builder);
    }

    record Payment(boolean ok, String reason) {
    }

    /** {@code POST billing-service/api/charge}. 402 → отказ с причиной от billing; 5xx и таймауты — исключения. */
    Payment charge(long orderId, int amount, boolean resilient, Steps steps) {
        NeighbourHttp.Reply reply = http.call("/api/charge",
                Map.of("orderId", orderId, "amount", amount), resilient, steps);
        return reply.status() == HttpStatus.PAYMENT_REQUIRED.value()
                ? new Payment(false, reply.error())
                : new Payment(true, null);
    }

    /** Предохранитель «billing» — для панели через SyncOrderFlow. */
    CircuitBreaker breaker() {
        return http.breaker();
    }
}
