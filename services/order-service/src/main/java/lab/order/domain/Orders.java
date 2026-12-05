package lab.order.domain;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Таблица заказов. trace_id сохраняется, чтобы панель могла открыть трассу заказа. */
@Component
public class Orders {
    private final JdbcTemplate jdbc;
    private final Tracer tracer;

    public Orders(JdbcTemplate jdbc, Tracer tracer) {
        this.jdbc = jdbc;
        this.tracer = tracer;
    }

    /**
     * Новая строка в orders с traceId текущего span'а (берётся из {@link Tracer}), чтобы панель открыла трассу заказа.
     *
     * @return id нового заказа
     */
    public long create(String item, int qty, int amount, String mode, String status) {
        Span span = tracer.currentSpan();
        String traceId = span == null ? null : span.context().traceId();
        return jdbc.queryForObject("insert into orders(item, qty, amount, mode, status, trace_id) "
                + "values (?, ?, ?, ?, ?, ?) returning id", Long.class, item, qty, amount, mode, status, traceId);
    }

    /** Записать итог заказа: статус, пояснение и полное время. Вызывает синхронный сценарий в конце. */
    public void finish(long id, String status, String note, long elapsedMs) {
        jdbc.update("update orders set status = ?, note = ?, elapsed_ms = ?, updated_at = now() where id = ?",
                status, note, elapsedMs, id);
    }
}
