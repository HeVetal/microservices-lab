package lab.order.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import lab.order.messaging.EventPublisher;
import lab.order.messaging.Transport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * Outbox relay: раз в 300 мс отправляет неотправленные события в брокер.
 * Брокер лежит — события спокойно ждут в таблице и уйдут, когда он поднимется.
 * Гарантия at-least-once: если упадём между отправкой и отметкой published_at — отправим повторно,
 * поэтому потребители обязаны быть идемпотентными.
 * <p>
 * У каждого транспорта свой поток (spring.task.scheduling.pool.size=2): иначе зависшая отправка
 * в упавшую Kafka (до 3 с на попытку) задерживала бы и события RabbitMQ — head-of-line blocking.
 */
@Component
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final Outbox outbox;
    private final Map<Transport, EventPublisher> publishers = new EnumMap<>(Transport.class);
    private final Tracer tracer;

    public OutboxRelay(Outbox outbox, List<EventPublisher> publishers, Tracer tracer) {
        this.outbox = outbox;
        this.tracer = tracer;
        publishers.forEach(p -> this.publishers.put(p.transport(), p));
    }

    /** Тик потока RabbitMQ: отправить накопившиеся RABBIT-события через {@link EventPublisher} RabbitMQ. */
    @Scheduled(fixedDelay = 300)
    public void relayRabbit() {
        relay(Transport.RABBIT);
    }

    /** Тик потока Kafka: то же для KAFKA-событий. Отдельный метод — отдельный поток, Kafka не задерживает RabbitMQ. */
    @Scheduled(fixedDelay = 300)
    public void relayKafka() {
        relay(Transport.KAFKA);
    }

    /**
     * Берёт из {@link Outbox} до 20 неотправленных событий транспорта и отправляет по одному.
     * На первой ошибке останавливается до следующего тика, чтобы не нарушить порядок событий.
     */
    private void relay(Transport transport) {
        for (Outbox.Pending event : outbox.pending(transport, 20)) {
            try {
                publish(transport, event);
                outbox.markPublished(event.id());
            } catch (Exception e) {
                outbox.markFailed(event.id(), e);
                log.warn("{} недоступен, событие {} подождёт: {}", transport, event.id(), e.getMessage());
                return; // сохраняем порядок: следующие события этого транспорта не обгоняют
            }
        }
    }

    /** Публикация с восстановлением родительского span — иначе трасса оборвётся на outbox. */
    private void publish(Transport transport, Outbox.Pending event) {
        Span.Builder builder = tracer.spanBuilder().name("outbox relay " + event.eventType() + " → " + transport)
                .kind(Span.Kind.PRODUCER);
        if (event.traceparent() != null) {
            String[] p = event.traceparent().split("-");
            TraceContext parent = tracer.traceContextBuilder().traceId(p[1]).spanId(p[2]).sampled(true).build();
            builder.setParent(parent);
        }
        Span span = builder.start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            publishers.get(transport).publish(event.eventType(), event.key(), event.payload()); // ждёт подтверждения брокера
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }
}
