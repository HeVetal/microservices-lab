package lab.billing;

import lab.common.Chaos;
import lab.common.EventBus;
import lab.common.LabCommonConfig.Idempotency;
import lab.common.LabEvent;
import lab.common.LabWebSupport.LabException;
import lab.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Биллинг: списывает деньги с единственного счёта «customer».
 * Синхронно — POST /api/charge, асинхронно — слушает inventory.reserved
 * и публикует payment.completed / payment.failed.
 */
@SpringBootApplication(scanBasePackages = "lab")
public class BillingApplication {
    static final String QUEUE = "billing.q";

    public static void main(String[] args) {
        SpringApplication.run(BillingApplication.class, args);
    }

    @Bean
    Declarables billingQueue() {
        return Topics.queueWithDlq(QUEUE, Topics.INVENTORY_RESERVED);
    }

    record ChargeRequest(long orderId, int amount) {
    }

    @Service
    static class Billing {
        private final JdbcTemplate jdbc;

        Billing(JdbcTemplate jdbc) {
            this.jdbc = jdbc;
        }

        /** Идемпотентно по orderId: повторная оплата того же заказа деньги второй раз не спишет. */
        @Transactional
        public Map<String, Object> charge(long orderId, int amount, String via) {
            List<Map<String, Object>> existing = jdbc.queryForList(
                    "select status, reason from payment where order_id = ?", orderId);
            if (!existing.isEmpty()) {
                return existing.get(0);
            }
            int balance = jdbc.queryForObject(
                    "select balance from account where id = 'customer' for update", Integer.class);
            String status = balance >= amount ? "COMPLETED" : "FAILED";
            String reason = status.equals("FAILED") ? "Недостаточно средств: баланс " + balance + ", нужно " + amount : null;
            if (status.equals("COMPLETED")) {
                jdbc.update("update account set balance = balance - ? where id = 'customer'", amount);
            }
            jdbc.update("insert into payment(order_id, amount, status, via, reason) values (?, ?, ?, ?, ?)",
                    orderId, amount, status, via, reason);
            return reason == null ? Map.of("status", status) : Map.of("status", status, "reason", reason);
        }
    }

    @RestController
    static class Api {
        private final Billing billing;
        private final JdbcTemplate jdbc;
        private final AmqpAdmin admin;
        private final Consumer consumer;

        Api(Billing billing, JdbcTemplate jdbc, AmqpAdmin admin, Consumer consumer) {
            this.billing = billing;
            this.jdbc = jdbc;
            this.admin = admin;
            this.consumer = consumer;
        }

        @PostMapping("/api/charge")
        public Map<String, Object> charge(@RequestBody ChargeRequest req) {
            Map<String, Object> result = billing.charge(req.orderId(), req.amount(), "HTTP");
            if (!"COMPLETED".equals(result.get("status"))) {
                throw new LabException(402, String.valueOf(result.get("reason")));
            }
            return result;
        }

        @GetMapping("/api/state")
        public Map<String, Object> state() {
            return Map.of(
                    "balance", jdbc.queryForObject("select balance from account where id = 'customer'", Integer.class),
                    "payments", jdbc.queryForList(
                            "select order_id, amount, status, via, reason, to_char(created_at, 'HH24:MI:SS') as at "
                                    + "from payment order by created_at desc limit 15"),
                    "duplicatesSkipped", consumer.duplicates().get());
        }

        @PostMapping("/api/reset")
        public Map<String, Object> reset() {
            jdbc.update("truncate payment, processed_event");
            jdbc.update("update account set balance = 1000 where id = 'customer'");
            admin.purgeQueue(QUEUE, false);
            admin.purgeQueue(QUEUE + ".dlq", false);
            consumer.duplicates().set(0);
            return Map.of("ok", true);
        }
    }

    @Service
    static class Consumer {
        private static final Logger log = LoggerFactory.getLogger(Consumer.class);
        private final AtomicInteger duplicates = new AtomicInteger();

        private final Billing billing;
        private final Idempotency idempotency;
        private final EventBus bus;
        private final Chaos chaos;

        Consumer(Billing billing, Idempotency idempotency, EventBus bus, Chaos chaos) {
            this.billing = billing;
            this.idempotency = idempotency;
            this.bus = bus;
            this.chaos = chaos;
        }

        public AtomicInteger duplicates() {
            return duplicates;
        }

        @RabbitListener(queues = QUEUE)
        @Transactional
        public void onRabbit(LabEvent event) {
            handle(event, EventBus.RABBIT);
        }

        @KafkaListener(topics = "#{'${lab.topics}'.split(',')}")
        @Transactional
        public void onKafka(ConsumerRecord<String, LabEvent> record) {
            handle(record.value(), EventBus.KAFKA);
        }

        private void handle(LabEvent event, String transport) {
            chaos.apply("consumer " + event.type());
            if (!idempotency.firstTime(event.eventId())) {
                duplicates.incrementAndGet();
                log.warn("Дубль события {} — пропускаю", event.eventId());
                return;
            }
            Map<String, Object> result = billing.charge(event.orderId(), event.amount(), transport);
            boolean ok = "COMPLETED".equals(result.get("status"));
            String key = ok ? Topics.PAYMENT_COMPLETED : Topics.PAYMENT_FAILED;
            bus.publish(transport, key, LabEvent.of(key, event.orderId(), event.item(),
                    event.qty(), event.amount(), ok ? null : String.valueOf(result.get("reason"))));
        }
    }
}
