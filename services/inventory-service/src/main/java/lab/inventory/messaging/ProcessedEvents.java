package lab.inventory.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Идемпотентный потребитель: запоминаем eventId в своей базе, в той же транзакции, что и обработку.
 * Брокер гарантирует доставку «как минимум один раз», поэтому дубль — нормальная ситуация.
 */
@Component
public class ProcessedEvents {
    private static final Logger log = LoggerFactory.getLogger(ProcessedEvents.class);

    private final JdbcTemplate jdbc;
    private final AtomicInteger duplicatesSkipped = new AtomicInteger();

    public ProcessedEvents(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** true — событие новое, его надо обработать; false — дубль, пропускаем. */
    public boolean firstTime(String eventId) {
        boolean first = jdbc.update("insert into processed_event(event_id) values (?) on conflict do nothing", eventId) == 1;
        if (!first) {
            duplicatesSkipped.incrementAndGet();
            log.warn("Дубль события {} — пропускаю", eventId);
        }
        return first;
    }

    /** Счётчик пропущенных дублей с момента старта. Показывает панель, обнуляет /lab/reset. */
    public AtomicInteger duplicatesSkipped() {
        return duplicatesSkipped;
    }
}
