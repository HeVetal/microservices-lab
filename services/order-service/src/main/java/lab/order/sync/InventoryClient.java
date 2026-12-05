package lab.order.sync;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.Map;

/** Склад по HTTP. 409 — товара не хватает: это бизнес-отказ, а не сбой. */
@Component
class InventoryClient {
    private final NeighbourHttp http;

    InventoryClient(RestClient.Builder builder, @Value("${clients.inventory-url}") String url) {
        this.http = new NeighbourHttp("inventory", url, builder);
    }

    record Reservation(boolean ok, String reason) {
    }

    /** {@code POST inventory-service/api/reserve}. 409 → отказ с причиной от склада; 5xx и таймауты — исключения. */
    Reservation reserve(long orderId, String item, int qty, boolean resilient, Steps steps) {
        NeighbourHttp.Reply reply = http.call("/api/reserve",
                Map.of("orderId", orderId, "item", item, "qty", qty), resilient, steps);
        return reply.status() == HttpStatus.CONFLICT.value()
                ? new Reservation(false, reply.error())
                : new Reservation(true, null);
    }

    /** Компенсация: {@code POST inventory-service/api/release}. Один вызов без ретраев — если не прошёл, бросает исключение. */
    void release(long orderId) {
        http.callOnce("/api/release", Map.of("orderId", orderId));
    }

    /** Предохранитель «inventory» — для панели через SyncOrderFlow. */
    CircuitBreaker breaker() {
        return http.breaker();
    }
}
