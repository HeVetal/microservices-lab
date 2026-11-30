package lab.order.events;

/** Принимаем от inventory: товара не хватило. Остальные поля события нам не нужны — их не описываем. */
public record InventoryRejected(String eventId, long orderId, String reason) {
}
