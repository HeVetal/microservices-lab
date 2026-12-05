package lab.billing.messaging;

import lab.billing.domain.BillingService;
import lab.billing.events.EventTypes;
import lab.billing.events.InventoryReserved;
import lab.billing.events.PaymentCompleted;
import lab.billing.events.PaymentFailed;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Шаг асинхронной саги на стороне биллинга. Ответ уходит тем же брокером, через который пришло событие.
 * Публикация внутри транзакции — упрощение: в проде для этого outbox, как в order-service.
 */
@Service
public class BillingSaga {
    private final BillingService billing;
    private final ProcessedEvents processed;

    public BillingSaga(BillingService billing, ProcessedEvents processed) {
        this.billing = billing;
        this.processed = processed;
    }

    /**
     * Товар зарезервирован: списать деньги в {@link BillingService} и ответить через {@code reply} событием
     * payment.completed (его ждёт order) или payment.failed (его ждут order и inventory). Дубль пропускаем.
     */
    @Transactional
    public void onInventoryReserved(InventoryReserved e, EventPublisher reply) {
        if (!processed.firstTime(e.eventId())) {
            return;
        }
        BillingService.Payment payment = billing.charge(e.orderId(), e.amount(), reply.transport().name());
        if (payment.completed()) {
            reply.publish(EventTypes.PAYMENT_COMPLETED, e.orderId(), PaymentCompleted.of(e.orderId(), e.amount()));
        } else {
            reply.publish(EventTypes.PAYMENT_FAILED, e.orderId(), PaymentFailed.of(e.orderId(), e.amount(), payment.reason()));
        }
    }
}
