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

    @Transactional
    public void onInventoryRejected(InventoryRejected e) {
        finish(e.eventId(), e.orderId(), "REJECTED", e.reason());
    }

    @Transactional
    public void onPaymentCompleted(PaymentCompleted e) {
        finish(e.eventId(), e.orderId(), "CONFIRMED", null);
    }

    @Transactional
    public void onPaymentFailed(PaymentFailed e) {
        finish(e.eventId(), e.orderId(), "PAYMENT_FAILED", e.reason());
    }

    private void finish(String eventId, long orderId, String status, String note) {
        if (!processed.firstTime(eventId)) {
            return;
        }
        jdbc.update("update orders set status = ?, note = ?, updated_at = now(), "
                + "elapsed_ms = (extract(epoch from now() - created_at) * 1000)::bigint "
                + "where id = ? and mode <> 'SYNC'", status, note, orderId);
    }
}
