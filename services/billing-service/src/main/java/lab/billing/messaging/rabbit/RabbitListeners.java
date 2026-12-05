package lab.billing.messaging.rabbit;

import lab.billing.events.InventoryReserved;
import lab.billing.messaging.BillingSaga;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/** Вход из RabbitMQ. Ответ уходит тоже через RabbitMQ. */
@Component
public class RabbitListeners {
    private final BillingSaga saga;
    private final RabbitEventPublisher reply;

    public RabbitListeners(BillingSaga saga, RabbitEventPublisher reply) {
        this.saga = saga;
        this.reply = reply;
    }

    /** inventory.reserved от inventory-service → списание в {@link BillingSaga}. Ответ уходит через RabbitMQ. */
    @RabbitListener(queues = RabbitConfig.INVENTORY_RESERVED_QUEUE)
    public void onInventoryReserved(InventoryReserved event) {
        saga.onInventoryReserved(event, reply);
    }
}
