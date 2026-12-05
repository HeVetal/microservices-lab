package lab.billing.events;

import java.time.Instant;
import java.util.UUID;

/** Публикуем: оплата не прошла. Слушают order (статус заказа) и inventory (снять резерв). */
public record PaymentFailed(String eventId, long orderId, int amount, String reason, Instant occurredAt) {
    /** Новое событие с уникальным eventId и причиной отказа. Создаёт BillingSaga, когда денег не хватило. */
    public static PaymentFailed of(long orderId, int amount, String reason) {
        return new PaymentFailed(UUID.randomUUID().toString(), orderId, amount, reason, Instant.now());
    }
}
