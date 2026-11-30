package lab.order.messaging.rabbit;

import lab.order.async.OrderSaga;
import lab.order.events.InventoryRejected;
import lab.order.events.PaymentCompleted;
import lab.order.events.PaymentFailed;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/** Вход из RabbitMQ: по слушателю на очередь, дальше — в общую логику саги. */
@Component
public class RabbitListeners {
    private final OrderSaga saga;

    public RabbitListeners(OrderSaga saga) {
        this.saga = saga;
    }

    @RabbitListener(queues = RabbitConfig.INVENTORY_REJECTED_QUEUE)
    public void onInventoryRejected(InventoryRejected event) {
        saga.onInventoryRejected(event);
    }

    @RabbitListener(queues = RabbitConfig.PAYMENT_COMPLETED_QUEUE)
    public void onPaymentCompleted(PaymentCompleted event) {
        saga.onPaymentCompleted(event);
    }

    @RabbitListener(queues = RabbitConfig.PAYMENT_FAILED_QUEUE)
    public void onPaymentFailed(PaymentFailed event) {
        saga.onPaymentFailed(event);
    }
}
