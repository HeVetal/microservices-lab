package lab.order;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import lab.common.KafkaSetup;
import lab.common.LabWebSupport.LabException;
import lab.common.Topics;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Declarables;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Заказы — точка входа. Один и тот же заказ можно провести двумя способами:
 * <ul>
 *   <li>SYNC  — order → HTTP → inventory → HTTP → billing, клиент ждёт всю цепочку;</li>
 *   <li>RABBIT / KAFKA — заказ + событие в outbox, клиент сразу получает 202, дальше сага через брокер.</li>
 * </ul>
 */
@SpringBootApplication(scanBasePackages = "lab")
public class OrderApplication {
    static final String QUEUE = "order.q";
    static final Map<String, Integer> PRICES = Map.of("racket", 120, "balls", 5, "shoes", 80);

    public static void main(String[] args) {
        SpringApplication.run(OrderApplication.class, args);
    }

    @Bean
    Declarables orderQueue() {
        return Topics.queueWithDlq(QUEUE, Topics.INVENTORY_REJECTED, Topics.PAYMENT_COMPLETED, Topics.PAYMENT_FAILED);
    }

    record OrderRequest(String item, int qty, boolean resilient, String transport) {
        int amount() {
            Integer price = PRICES.get(item);
            if (price == null || qty <= 0) {
                throw new LabException(400, "Неизвестный товар или количество");
            }
            return price * qty;
        }
    }

    @RestController
    static class Api {
        private final SyncFlow sync;
        private final AsyncFlow async;
        private final JdbcTemplate jdbc;
        private final AmqpAdmin admin;
        private final KafkaSetup.KafkaTools kafka;

        Api(SyncFlow sync, AsyncFlow async, JdbcTemplate jdbc, AmqpAdmin admin, KafkaSetup.KafkaTools kafka) {
            this.sync = sync;
            this.async = async;
            this.jdbc = jdbc;
            this.admin = admin;
            this.kafka = kafka;
        }

        @PostMapping("/api/orders/sync")
        public Map<String, Object> createSync(@RequestBody OrderRequest req) {
            return sync.placeOrder(req);
        }

        @PostMapping("/api/orders/async")
        public ResponseEntity<Map<String, Object>> createAsync(@RequestBody OrderRequest req) {
            return ResponseEntity.status(HttpStatus.ACCEPTED).body(async.placeOrder(req));
        }

        /** Положить в outbox копию order.created с тем же eventId — проверка идемпотентности потребителя. */
        @PostMapping("/api/orders/{id}/duplicate")
        public Map<String, Object> duplicate(@PathVariable long id) {
            return async.duplicateEvent(id);
        }

        @GetMapping("/api/state")
        public Map<String, Object> state() {
            Map<String, Object> state = new LinkedHashMap<>();
            state.put("orders", jdbc.queryForList(
                    "select id, item, qty, amount, mode, status, note, trace_id, elapsed_ms, "
                            + "to_char(updated_at, 'HH24:MI:SS') as at from orders order by id desc limit 20"));
            state.put("outboxPending", jdbc.queryForObject(
                    "select count(*) from outbox where published_at is null", Integer.class));
            state.put("outbox", jdbc.queryForList(
                    "select id, routing_key, attempts, last_error, to_char(created_at, 'HH24:MI:SS') as created, "
                            + "to_char(published_at, 'HH24:MI:SS') as published from outbox order by id desc limit 10"));
            state.put("circuitBreakers", List.of(cb(sync.inventoryBreaker()), cb(sync.billingBreaker())));
            return state;
        }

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

        @PostMapping("/api/reset")
        public Map<String, Object> reset() {
            jdbc.update("truncate orders, outbox, processed_event restart identity");
            admin.purgeQueue(QUEUE, false);
            admin.purgeQueue(QUEUE + ".dlq", false);
            sync.inventoryBreaker().reset();
            sync.billingBreaker().reset();
            try {
                kafka.purge(); // в Kafka нельзя «очистить» топик как очередь — удаляем записи до текущего offset
            } catch (Exception e) {
                return Map.of("ok", true, "kafka", "не очищена: " + e.getMessage());
            }
            return Map.of("ok", true);
        }
    }
}
