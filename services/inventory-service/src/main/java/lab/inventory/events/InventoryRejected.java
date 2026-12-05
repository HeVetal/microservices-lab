package lab.inventory.events;

import java.time.Instant;
import java.util.UUID;

/** Публикуем: товара не хватило, заказ отклонён. */
public record InventoryRejected(String eventId, long orderId, String item, int qty, String reason, Instant occurredAt) {
    /** Новое событие с уникальным eventId. Создаёт InventorySaga, когда товара не хватило. */
    public static InventoryRejected of(long orderId, String item, int qty, String reason) {
        return new InventoryRejected(UUID.randomUUID().toString(), orderId, item, qty, reason, Instant.now());
    }
}
