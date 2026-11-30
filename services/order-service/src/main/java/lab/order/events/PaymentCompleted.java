package lab.order.events;

/** Принимаем от billing: оплата прошла. */
public record PaymentCompleted(String eventId, long orderId) {
}
