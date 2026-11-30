package lab.inventory.events;

/** Принимаем от billing: оплата не прошла — резерв надо снять. Причина складу не нужна. */
public record PaymentFailed(String eventId, long orderId) {
}
