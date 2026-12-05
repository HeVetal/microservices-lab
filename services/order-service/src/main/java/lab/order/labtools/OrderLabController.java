package lab.order.labtools;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import lab.order.events.EventTypes;
import lab.order.messaging.ProcessedEvents;
import lab.order.outbox.Outbox;
import lab.order.sync.SyncOrderFlow;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Служебное для панели стенда. В настоящем сервисе этого нет: панель заглядывает в базу
 * и умеет её сбрасывать. Не трассируется и не ломается хаосом (/lab/**).
 */
@RestController
@RequestMapping("/lab")
public class OrderLabController {
    private final JdbcTemplate jdbc;
    private final Outbox outbox;
    private final SyncOrderFlow sync;
    private final ProcessedEvents processed;

    public OrderLabController(JdbcTemplate jdbc, Outbox outbox, SyncOrderFlow sync, ProcessedEvents processed) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.sync = sync;
        this.processed = processed;
    }

    /**
     * Всё, что панель показывает про order-service: последние заказы, outbox, предохранители из
     * {@link SyncOrderFlow#breakers()} и счётчик дублей. Панель опрашивает его раз в 1.5 с.
     */
    @GetMapping("/state")
    public Map<String, Object> state() {
        Map<String, Object> state = new LinkedHashMap<>();
        state.put("orders", jdbc.queryForList(
                "select id, item, qty, amount, mode, status, note, trace_id, elapsed_ms, "
                        + "to_char(updated_at, 'HH24:MI:SS') as at from orders order by id desc limit 20"));
        state.put("outboxPending", outbox.pendingCount());
        state.put("outbox", outbox.latest(10));
        state.put("circuitBreakers", sync.breakers().stream().map(OrderLabController::cb).toList());
        state.put("duplicatesSkipped", processed.duplicatesSkipped().get());
        return state;
    }

    /** Состояние и метрики одного предохранителя Resilience4j в виде, удобном панели. */
    private static Map<String, Object> cb(CircuitBreaker cb) {
        CircuitBreaker.Metrics m = cb.getMetrics();
        return Map.of(
                "name", cb.getName(),
                "state", cb.getState().name(),
                "failureRate", m.getFailureRate(),
                "failed", m.getNumberOfFailedCalls(),
                "ok", m.getNumberOfSuccessfulCalls(),
                "rejected", m.getNumberOfNotPermittedCalls());
    }

    /** Очистить базу и предохранители. Брокеры чистит lab-console. */
    @PostMapping("/reset")
    public Map<String, Object> reset() {
        jdbc.update("truncate orders, outbox, processed_event restart identity");
        sync.breakers().forEach(CircuitBreaker::reset);
        processed.duplicatesSkipped().set(0);
        return Map.of("ok", true);
    }

    /** Положить в outbox копию order.created с тем же eventId — проверка идемпотентности потребителей. */
    @PostMapping("/orders/{id}/duplicate-event")
    public Map<String, Object> duplicate(@PathVariable long id) {
        int copied = jdbc.update("insert into outbox(event_id, routing_key, message_key, payload, traceparent, transport) "
                + "select event_id, routing_key, message_key, payload, traceparent, transport from outbox "
                + "where routing_key = ? and message_key = ? order by id limit 1",
                EventTypes.ORDER_CREATED, String.valueOf(id));
        if (copied == 0) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Для заказа " + id + " нет события (это HTTP-заказ?)");
        }
        return Map.of("ok", true, "note", "В outbox добавлена копия order.created с тем же eventId");
    }
}
