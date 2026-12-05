package lab.order.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import lab.order.messaging.Transport;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * Transactional outbox: событие пишется в таблицу в той же транзакции, что и бизнес-данные.
 * Отправкой в брокер занимается {@link OutboxRelay}. Заказ и событие не могут «разъехаться»:
 * либо сохранились оба, либо ни одного.
 */
@Component
public class Outbox {
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final Tracer tracer;

    public Outbox(JdbcTemplate jdbc, ObjectMapper mapper, Tracer tracer) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.tracer = tracer;
    }

    record Pending(long id, String eventType, String key, String payload, String traceparent) {
    }

    /** Вызывать внутри транзакции бизнес-операции. traceparent сохраняем, чтобы трасса не порвалась. */
    public void add(String eventId, String eventType, String key, Object event, Transport transport) {
        Span span = tracer.currentSpan();
        String traceparent = span == null ? null
                : "00-" + span.context().traceId() + "-" + span.context().spanId() + "-01";
        jdbc.update("insert into outbox(event_id, routing_key, message_key, payload, traceparent, transport) "
                + "values (?, ?, ?, ?, ?, ?)", eventId, eventType, key, json(event), traceparent, transport.name());
    }

    /** Неотправленные события одного транспорта в порядке записи. Читает {@link OutboxRelay} на каждом тике. */
    List<Pending> pending(Transport transport, int limit) {
        return jdbc.query("select id, routing_key, message_key, payload, traceparent from outbox "
                        + "where published_at is null and transport = ? order by id limit ?",
                (rs, i) -> new Pending(rs.getLong("id"), rs.getString("routing_key"), rs.getString("message_key"),
                        rs.getString("payload"), rs.getString("traceparent")),
                transport.name(), limit);
    }

    /** Брокер подтвердил приём: событие больше не отправляем. Вызывает {@link OutboxRelay}. */
    void markPublished(long id) {
        jdbc.update("update outbox set published_at = now(), attempts = attempts + 1 where id = ?", id);
    }

    /** Отправка не удалась: увеличить счётчик попыток и запомнить ошибку. Событие останется в очереди на отправку. */
    void markFailed(long id, Exception e) {
        jdbc.update("update outbox set attempts = attempts + 1, last_error = ? where id = ?",
                e.getClass().getSimpleName() + ": " + e.getMessage(), id);
    }

    /** Сколько событий всех транспортов ждут отправки. Для счётчика «outbox: N ждут» в панели. */
    public int pendingCount() {
        return jdbc.queryForObject("select count(*) from outbox where published_at is null", Integer.class);
    }

    /** Последние события outbox, отправленные и нет, с попытками и ошибкой. Для таблицы в панели. */
    public List<Map<String, Object>> latest(int limit) {
        return jdbc.queryForList("select id, routing_key, transport, attempts, last_error, "
                + "to_char(created_at, 'HH24:MI:SS') as created, to_char(published_at, 'HH24:MI:SS') as published "
                + "from outbox order by id desc limit ?", limit);
    }

    /** Событие → JSON через ObjectMapper Spring. В outbox хранится готовый текст, relay отправляет его как есть. */
    private String json(Object event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
