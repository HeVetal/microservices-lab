package lab.billing.events;

import java.time.Instant;
import java.util.UUID;

/** Публикуем: деньги списаны. */
public record PaymentCompleted(String eventId, long orderId, int amount, Instant occurredAt) {
    /** Новое событие с уникальным eventId. Создаёт BillingSaga после успешного списания. */
    public static PaymentCompleted of(long orderId, int amount) {
        return new PaymentCompleted(UUID.randomUUID().toString(), orderId, amount, Instant.now());
    }
}
