package lab.billing.events;

/** Принимаем от inventory: товар зарезервирован. Биллингу нужны только заказ и сумма. */
public record InventoryReserved(String eventId, long orderId, int amount) {
}
