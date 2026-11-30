package lab.order.async;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import lab.order.domain.Catalog;
import lab.order.events.EventTypes;
import lab.order.events.OrderCreated;
import lab.order.messaging.Transport;
import lab.order.outbox.Outbox;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Асинхронный заказ — первый шаг саги (хореография: без центрального оркестратора, каждый реагирует на события):
 * <pre>
 *  order: заказ PENDING + outbox ──order.created──▶ inventory ──inventory.reserved──▶ billing
 *                                                       │                               │
 *          ◀────────────── inventory.rejected ──────────┘   ◀── payment.completed ──────┤
 *          ◀──────────────────────────────────────────────────── payment.failed ────────┘──▶ inventory (снять резерв)
 * </pre>
 * Транспорт выбирается при создании заказа: RABBIT или KAFKA. Вся сага идёт через выбранный брокер.
 * Итоговые события обрабатывает {@link OrderSaga}.
 */
@Service
public class AsyncOrderFlow {
    private final JdbcTemplate jdbc;
    private final Outbox outbox;
    private final Tracer tracer;

    public AsyncOrderFlow(JdbcTemplate jdbc, Outbox outbox, Tracer tracer) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.tracer = tracer;
    }

    /** Заказ и событие — в одной локальной транзакции. Брокер здесь вообще не трогаем. */
    @Transactional
    public Map<String, Object> placeOrder(String item, int qty, Transport transport) {
        int amount = Catalog.amount(item, qty);
        Span span = tracer.currentSpan();
        String traceId = span == null ? null : span.context().traceId();

        Long id = jdbc.queryForObject("insert into orders(item, qty, amount, mode, status, trace_id) "
                + "values (?, ?, ?, ?, 'PENDING', ?) returning id", Long.class,
                item, qty, amount, transport.name(), traceId);
        OrderCreated event = OrderCreated.of(id, item, qty, amount);
        outbox.add(event.eventId(), EventTypes.ORDER_CREATED, String.valueOf(id), event, transport);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", id);
        result.put("status", "PENDING");
        result.put("note", "Принято (" + transport + "). Итог придёт событием — смотрите таблицу заказов.");
        return result;
    }
}
