package lab.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import lab.common.Chaos;
import lab.common.EventBus;
import lab.common.LabCommonConfig.Idempotency;
import lab.common.LabEvent;
import lab.common.LabWebSupport.LabException;
import lab.common.Topics;
import lab.order.OrderApplication.OrderRequest;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Асинхронная сага (хореография — без центрального оркестратора, каждый реагирует на события):
 * <pre>
 *  order: заказ PENDING + outbox ──order.created──▶ inventory ──inventory.reserved──▶ billing
 *                                                       │                               │
 *          ◀────────────── inventory.rejected ──────────┘   ◀── payment.completed ──────┤
 *          ◀──────────────────────────────────────────────────── payment.failed ────────┘──▶ inventory (снять резерв)
 * </pre>
 * Транспорт выбирается при создании заказа: RABBIT или KAFKA. Вся сага идёт через выбранный брокер.
 */
@Service
public class AsyncFlow {
    private static final Logger log = LoggerFactory.getLogger(AsyncFlow.class);

    private final JdbcTemplate jdbc;
    private final EventBus bus;
    private final ObjectMapper mapper;
    private final Tracer tracer;
    private final Idempotency idempotency;
    private final Chaos chaos;

    public AsyncFlow(JdbcTemplate jdbc, EventBus bus, ObjectMapper mapper, Tracer tracer,
                     Idempotency idempotency, Chaos chaos) {
        this.jdbc = jdbc;
        this.bus = bus;
        this.mapper = mapper;
        this.tracer = tracer;
        this.idempotency = idempotency;
        this.chaos = chaos;
    }

    /** Заказ и событие — в одной локальной транзакции. Брокер здесь вообще не трогаем. */
    @Transactional
    public Map<String, Object> placeOrder(OrderRequest req) {
        int amount = req.amount();
        String transport = EventBus.KAFKA.equals(req.transport()) ? EventBus.KAFKA : EventBus.RABBIT;
        Span span = tracer.currentSpan();
        String traceId = span == null ? null : span.context().traceId();
        String traceparent = span == null ? null
                : "00-" + span.context().traceId() + "-" + span.context().spanId() + "-01";

        Long id = jdbc.queryForObject("insert into orders(item, qty, amount, mode, status, trace_id) "
                + "values (?, ?, ?, ?, 'PENDING', ?) returning id", Long.class,
                req.item(), req.qty(), amount, transport, traceId);
        LabEvent event = LabEvent.of(Topics.ORDER_CREATED, id, req.item(), req.qty(), amount, null);
        jdbc.update("insert into outbox(event_id, routing_key, payload, traceparent, transport) values (?, ?, ?, ?, ?)",
                event.eventId(), Topics.ORDER_CREATED, json(event), traceparent, transport);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", id);
        result.put("status", "PENDING");
        result.put("note", "Принято (" + transport + "). Итог придёт событием — смотрите таблицу заказов.");
        return result;
    }

    @Transactional
    public Map<String, Object> duplicateEvent(long orderId) {
        int copied = jdbc.update("insert into outbox(event_id, routing_key, payload, traceparent, transport) "
                + "select event_id, routing_key, payload, traceparent, transport from outbox "
                + "where routing_key = ? and payload::jsonb ->> 'orderId' = ? order by id limit 1",
                Topics.ORDER_CREATED, String.valueOf(orderId));
        if (copied == 0) {
            throw new LabException(404, "Для заказа " + orderId + " нет события (это SYNC-заказ?)");
        }
        return Map.of("ok", true, "note", "В outbox добавлена копия order.created с тем же eventId");
    }

    /**
     * Outbox relay: раз в 300 мс отправляет неотправленные события в брокер.
     * Брокер лежит — события спокойно ждут в таблице и уйдут, когда он поднимется.
     * Гарантия at-least-once: если упадём между отправкой и отметкой published_at — отправим повторно,
     * поэтому потребители обязаны быть идемпотентными.
     * <p>
     * У каждого транспорта свой поток (spring.task.scheduling.pool.size=2): иначе зависшая отправка
     * в упавшую Kafka (до 3 с на попытку) задерживала бы и события RabbitMQ — head-of-line blocking.
     */
    @Scheduled(fixedDelay = 300)
    public void relayRabbit() {
        relay(EventBus.RABBIT);
    }

    @Scheduled(fixedDelay = 300)
    public void relayKafka() {
        relay(EventBus.KAFKA);
    }

    private void relay(String transport) {
        List<Map<String, Object>> rows = jdbc.queryForList("select id, routing_key, payload, traceparent "
                + "from outbox where published_at is null and transport = ? order by id limit 20", transport);
        for (Map<String, Object> row : rows) {
            long id = ((Number) row.get("id")).longValue();
            try {
                publish(transport, (String) row.get("routing_key"), (String) row.get("payload"),
                        (String) row.get("traceparent"));
                jdbc.update("update outbox set published_at = now(), attempts = attempts + 1 where id = ?", id);
            } catch (Exception e) {
                jdbc.update("update outbox set attempts = attempts + 1, last_error = ? where id = ?",
                        e.getClass().getSimpleName() + ": " + e.getMessage(), id);
                log.warn("{} недоступен, событие {} подождёт: {}", transport, id, e.getMessage());
                return; // сохраняем порядок: следующие события этого транспорта не обгоняют
            }
        }
    }

    /** Публикация с восстановлением родительского span — иначе трасса оборвётся на outbox. */
    private void publish(String transport, String key, String payload, String traceparent) throws Exception {
        LabEvent event = mapper.readValue(payload, LabEvent.class);
        Span.Builder builder = tracer.spanBuilder().name("outbox relay " + key + " → " + transport)
                .kind(Span.Kind.PRODUCER);
        if (traceparent != null) {
            String[] p = traceparent.split("-");
            TraceContext parent = tracer.traceContextBuilder().traceId(p[1]).spanId(p[2]).sampled(true).build();
            builder.setParent(parent);
        }
        Span span = builder.start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            bus.publish(transport, key, event); // ждёт подтверждения брокера
        } catch (Exception e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }

    @RabbitListener(queues = OrderApplication.QUEUE)
    @Transactional
    public void onRabbit(LabEvent event, @Header(AmqpHeaders.RECEIVED_ROUTING_KEY) String key) {
        handle(event, key);
    }

    @KafkaListener(topics = "#{'${lab.topics}'.split(',')}")
    @Transactional
    public void onKafka(ConsumerRecord<String, LabEvent> record) {
        handle(record.value(), record.topic());
    }

    /** Финальные события саги меняют статус заказа. */
    private void handle(LabEvent event, String key) {
        chaos.apply("consumer " + key);
        if (!idempotency.firstTime(event.eventId())) {
            log.warn("Дубль события {} — пропускаю", event.eventId());
            return;
        }
        String status = switch (key) {
            case Topics.PAYMENT_COMPLETED -> "CONFIRMED";
            case Topics.PAYMENT_FAILED -> "PAYMENT_FAILED";
            case Topics.INVENTORY_REJECTED -> "REJECTED";
            default -> null;
        };
        if (status != null) {
            jdbc.update("update orders set status = ?, note = ?, updated_at = now(), "
                    + "elapsed_ms = (extract(epoch from now() - created_at) * 1000)::bigint "
                    + "where id = ? and mode <> 'SYNC'", status, event.reason(), event.orderId());
        }
    }

    private String json(LabEvent event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
