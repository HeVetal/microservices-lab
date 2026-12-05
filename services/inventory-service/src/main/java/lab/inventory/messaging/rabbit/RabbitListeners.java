package lab.inventory.messaging.rabbit;

import lab.inventory.events.OrderCreated;
import lab.inventory.events.PaymentFailed;
import lab.inventory.messaging.InventorySaga;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/** Вход из RabbitMQ: по слушателю на очередь. Ответ уходит тоже через RabbitMQ. */
@Component
public class RabbitListeners {
    private final InventorySaga saga;
    private final RabbitEventPublisher reply;

    public RabbitListeners(InventorySaga saga, RabbitEventPublisher reply) {
        this.saga = saga;
        this.reply = reply;
    }

    /** order.created от order-service → резерв в {@link InventorySaga}. Ответ уходит через RabbitMQ. */
    @RabbitListener(queues = RabbitConfig.ORDER_CREATED_QUEUE)
    public void onOrderCreated(OrderCreated event) {
        saga.onOrderCreated(event, reply);
    }

    /** payment.failed от billing-service → {@link InventorySaga} снимает резерв (компенсация). Ответа нет. Ответ уходит через RabbitMQ. */
    @RabbitListener(queues = RabbitConfig.PAYMENT_FAILED_QUEUE)
    public void onPaymentFailed(PaymentFailed event) {
        saga.onPaymentFailed(event);
    }
}
