package lab.billing.messaging.kafka;

import lab.billing.events.EventTypes;
import lab.billing.events.InventoryReserved;
import lab.billing.messaging.BillingSaga;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Вход из Kafka (consumer group = billing-service). Ответ уходит тоже через Kafka. */
@Component
public class KafkaListeners {
    private final BillingSaga saga;
    private final KafkaEventPublisher reply;

    public KafkaListeners(BillingSaga saga, KafkaEventPublisher reply) {
        this.saga = saga;
        this.reply = reply;
    }

    /** inventory.reserved от inventory-service → списание в {@link BillingSaga}. Ответ уходит через Kafka. */
    @KafkaListener(topics = EventTypes.INVENTORY_RESERVED)
    public void onInventoryReserved(InventoryReserved event) {
        saga.onInventoryReserved(event, reply);
    }
}
