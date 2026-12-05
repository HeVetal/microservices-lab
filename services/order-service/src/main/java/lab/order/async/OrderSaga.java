package lab.order.async;

import lab.order.events.InventoryRejected;
import lab.order.events.PaymentCompleted;
import lab.order.events.PaymentFailed;
import lab.order.messaging.ProcessedEvents;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Итоговые события саги меняют статус заказа. Через какой брокер пришло событие, здесь не важно:
 * слушатели RabbitMQ и Kafka (пакет messaging) просто передают его сюда.
 */
@Service
public class OrderSaga {
    private final JdbcTemplate jdbc;
    private final ProcessedEvents processed;

    public OrderSaga(JdbcTemplate jdbc, ProcessedEvents processed) {
        this.jdbc = jdbc;
        this.processed = processed;
    }

    /** Склад отказал: заказ → REJECTED с причиной от склада. Вызывают слушатели RabbitMQ и Kafka. */
    @Transactional
    public void onInventoryRejected(InventoryRejected e) {
        finish(e.eventId(), e.orderId(), "REJECTED", e.reason());
    }

    /** Оплата прошла: заказ → CONFIRMED, сага закончилась успешно. */
    @Transactional
    public void onPaymentCompleted(PaymentCompleted e) {
        finish(e.eventId(), e.orderId(), "CONFIRMED", null);
    }

    /** Оплата не прошла: заказ → PAYMENT_FAILED. Резерв снимет сам склад, он тоже слушает payment.failed. */
    @Transactional
    public void onPaymentFailed(PaymentFailed e) {
        finish(e.eventId(), e.orderId(), "PAYMENT_FAILED", e.reason());
    }

    /**
     * Общий финал саги: отметить eventId в {@link ProcessedEvents} (дубль — выходим) и записать итог в orders
     * вместе с полным временем от создания заказа. SYNC-заказы не трогаем: их итог пишет SyncOrderFlow.
     */
    private void finish(String eventId, long orderId, String status, String note) {
        if (!processed.firstTime(eventId)) {
            return;
        }
        jdbc.update("update orders set status = ?, note = ?, updated_at = now(), "
                + "elapsed_ms = (extract(epoch from now() - created_at) * 1000)::bigint "
                + "where id = ? and mode <> 'SYNC'", status, note, orderId);
    }
}
