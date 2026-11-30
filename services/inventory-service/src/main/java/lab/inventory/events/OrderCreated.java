package lab.inventory.events;

/** Принимаем от order: заказ создан. amount складу не нужен, но его надо передать дальше в billing. */
public record OrderCreated(String eventId, long orderId, String item, int qty, int amount) {
}
