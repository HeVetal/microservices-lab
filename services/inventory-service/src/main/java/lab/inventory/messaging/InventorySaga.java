package lab.inventory.messaging;

import lab.inventory.domain.InventoryService;
import lab.inventory.events.EventTypes;
import lab.inventory.events.InventoryRejected;
import lab.inventory.events.InventoryReserved;
import lab.inventory.events.OrderCreated;
import lab.inventory.events.PaymentFailed;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Шаг асинхронной саги на стороне склада. Ответ уходит тем же брокером, через который пришло событие:
 * слушатель передаёт сюда «свой» {@link EventPublisher}.
 * <p>
 * Одна транзакция на отметку «событие обработано» и изменение склада. Если упадём посередине —
 * откатится всё, брокер доставит сообщение повторно. Публикация ответа внутри транзакции — упрощение:
 * в проде для этого outbox, как в order-service.
 */
@Service
public class InventorySaga {
    private final InventoryService inventory;
    private final ProcessedEvents processed;

    public InventorySaga(InventoryService inventory, ProcessedEvents processed) {
        this.inventory = inventory;
        this.processed = processed;
    }

    /**
     * Заказ создан: зарезервировать товар в {@link InventoryService} и ответить через {@code reply}
     * событием inventory.reserved (его ждёт billing) или inventory.rejected (его ждёт order). Дубль пропускаем.
     */
    @Transactional
    public void onOrderCreated(OrderCreated e, EventPublisher reply) {
        if (!processed.firstTime(e.eventId())) {
            return;
        }
        String status = inventory.reserve(e.orderId(), e.item(), e.qty(), reply.transport().name());
        if (status.equals(InventoryService.RESERVED)) {
            reply.publish(EventTypes.INVENTORY_RESERVED, e.orderId(),
                    InventoryReserved.of(e.orderId(), e.item(), e.qty(), e.amount()));
        } else {
            reply.publish(EventTypes.INVENTORY_REJECTED, e.orderId(),
                    InventoryRejected.of(e.orderId(), e.item(), e.qty(), "Недостаточно товара '" + e.item() + "'"));
        }
    }

    /** Компенсация: оплата не прошла — вернуть товар на склад. */
    @Transactional
    public void onPaymentFailed(PaymentFailed e) {
        if (processed.firstTime(e.eventId())) {
            inventory.release(e.orderId());
        }
    }
}
