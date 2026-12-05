package lab.order.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Публикуем: заказ создан. eventId нужен потребителям для идемпотентности —
 * брокер гарантирует at-least-once, одно и то же сообщение может прийти дважды.
 */
public record OrderCreated(String eventId, long orderId, String item, int qty, int amount, Instant occurredAt) {
    /** Новое событие с уникальным eventId и временем создания. Вызывает AsyncOrderFlow перед записью в outbox. */
    public static OrderCreated of(long orderId, String item, int qty, int amount) {
        return new OrderCreated(UUID.randomUUID().toString(), orderId, item, qty, amount, Instant.now());
    }
}
