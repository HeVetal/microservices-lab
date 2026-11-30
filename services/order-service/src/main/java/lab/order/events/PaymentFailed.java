package lab.order.events;

/** Принимаем от billing: оплата не прошла. */
public record PaymentFailed(String eventId, long orderId, String reason) {
}
