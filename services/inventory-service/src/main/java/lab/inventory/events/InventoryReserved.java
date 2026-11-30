package lab.inventory.events;

import java.time.Instant;
import java.util.UUID;

/** Публикуем: товар зарезервирован, можно списывать деньги. */
public record InventoryReserved(String eventId, long orderId, String item, int qty, int amount, Instant occurredAt) {
    public static InventoryReserved of(long orderId, String item, int qty, int amount) {
        return new InventoryReserved(UUID.randomUUID().toString(), orderId, item, qty, amount, Instant.now());
    }
}
