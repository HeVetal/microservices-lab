package lab.order.messaging.kafka;

import lab.order.async.OrderSaga;
import lab.order.events.EventTypes;
import lab.order.events.InventoryRejected;
import lab.order.events.PaymentCompleted;
import lab.order.events.PaymentFailed;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Вход из Kafka: по слушателю на топик (consumer group = order-service), дальше — в общую логику саги. */
@Component
public class KafkaListeners {
    private final OrderSaga saga;

    public KafkaListeners(OrderSaga saga) {
        this.saga = saga;
    }

    /** Склад отказал (inventory.rejected от inventory-service) → {@link OrderSaga} ставит заказу REJECTED. */
    @KafkaListener(topics = EventTypes.INVENTORY_REJECTED)
    public void onInventoryRejected(InventoryRejected event) {
        saga.onInventoryRejected(event);
    }

    /** Оплата прошла (payment.completed от billing-service) → {@link OrderSaga} ставит заказу CONFIRMED. */
    @KafkaListener(topics = EventTypes.PAYMENT_COMPLETED)
    public void onPaymentCompleted(PaymentCompleted event) {
        saga.onPaymentCompleted(event);
    }

    /** Оплата не прошла (payment.failed от billing-service) → {@link OrderSaga} ставит заказу PAYMENT_FAILED. */
    @KafkaListener(topics = EventTypes.PAYMENT_FAILED)
    public void onPaymentFailed(PaymentFailed event) {
        saga.onPaymentFailed(event);
    }
}
