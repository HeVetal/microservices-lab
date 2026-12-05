package lab.inventory.messaging.kafka;

import lab.inventory.events.EventTypes;
import lab.inventory.events.OrderCreated;
import lab.inventory.events.PaymentFailed;
import lab.inventory.messaging.InventorySaga;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Вход из Kafka: по слушателю на топик (consumer group = inventory-service). Ответ уходит тоже через Kafka. */
@Component
public class KafkaListeners {
    private final InventorySaga saga;
    private final KafkaEventPublisher reply;

    public KafkaListeners(InventorySaga saga, KafkaEventPublisher reply) {
        this.saga = saga;
        this.reply = reply;
    }

    /** order.created от order-service → резерв в {@link InventorySaga}. Ответ уходит через Kafka. */
    @KafkaListener(topics = EventTypes.ORDER_CREATED)
    public void onOrderCreated(OrderCreated event) {
        saga.onOrderCreated(event, reply);
    }

    /** payment.failed от billing-service → {@link InventorySaga} снимает резерв (компенсация). Ответа нет. Ответ уходит через Kafka. */
    @KafkaListener(topics = EventTypes.PAYMENT_FAILED)
    public void onPaymentFailed(PaymentFailed event) {
        saga.onPaymentFailed(event);
    }
}
