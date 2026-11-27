package lab.inventory;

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
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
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
 * Склад. Умеет резервировать товар двумя путями:
 * синхронно — POST /api/reserve (его зовёт order-service по HTTP),
 * асинхронно — слушает order.created в брокере и отвечает событием inventory.reserved / inventory.rejected.
 */
@SpringBootApplication(scanBasePackages = "lab")
public class InventoryApplication {
    static final String QUEUE = "inventory.q";

    public static void main(String[] args) {
        SpringApplication.run(InventoryApplication.class, args);
    }

    @Bean
    Declarables inventoryQueue() {
        return Topics.queueWithDlq(QUEUE, Topics.ORDER_CREATED, Topics.PAYMENT_FAILED);
    }

    record ReserveRequest(long orderId, String item, int qty) {
    }

    record ReleaseRequest(long orderId) {
    }

    @Service
    static class Inventory {
        private final JdbcTemplate jdbc;

        Inventory(JdbcTemplate jdbc) {
            this.jdbc = jdbc;
        }

        /** Идемпотентно: повторный резерв того же заказа вернёт прежний результат. */
        @Transactional
        public String reserve(long orderId, String item, int qty, String via) {
            List<String> existing = jdbc.queryForList(
                    "select status from reservation where order_id = ?", String.class, orderId);
            if (!existing.isEmpty()) {
                return existing.get(0);
            }
            // select ... for update — блокируем строку, чтобы два параллельных заказа не «продали» один товар
            List<Integer> available = jdbc.queryForList(
                    "select available from stock where item = ? for update", Integer.class, item);
            String status = !available.isEmpty() && available.get(0) >= qty ? "RESERVED" : "REJECTED";
            if (status.equals("RESERVED")) {
                jdbc.update("update stock set available = available - ?, reserved = reserved + ? where item = ?",
                        qty, qty, item);
            }
            jdbc.update("insert into reservation(order_id, item, qty, status, via) values (?, ?, ?, ?, ?)",
                    orderId, item, qty, status, via);
            return status;
        }

        /** Компенсация: вернуть товар на склад, если заказ не оплатился. */
        @Transactional
        public boolean release(long orderId) {
            List<Map<String, Object>> rows = jdbc.queryForList(
                    "select item, qty from reservation where order_id = ? and status = 'RESERVED' for update", orderId);
            if (rows.isEmpty()) {
                return false;
            }
            Map<String, Object> r = rows.get(0);
            jdbc.update("update stock set available = available + ?, reserved = reserved - ? where item = ?",
                    r.get("qty"), r.get("qty"), r.get("item"));
            jdbc.update("update reservation set status = 'RELEASED', updated_at = now() where order_id = ?", orderId);
            return true;
        }
    }

    @RestController
    static class Api {
        private final Inventory inventory;
        private final JdbcTemplate jdbc;
        private final AmqpAdmin admin;
        private final Consumer consumer;

        Api(Inventory inventory, JdbcTemplate jdbc, AmqpAdmin admin, Consumer consumer) {
            this.inventory = inventory;
            this.jdbc = jdbc;
            this.admin = admin;
            this.consumer = consumer;
        }

        @PostMapping("/api/reserve")
        public Map<String, Object> reserve(@RequestBody ReserveRequest req) {
            String status = inventory.reserve(req.orderId(), req.item(), req.qty(), "HTTP");
            if (!status.equals("RESERVED")) {
                throw new LabException(409, "Недостаточно товара '" + req.item() + "'");
            }
            return Map.of("status", status);
        }

        @PostMapping("/api/release")
        public Map<String, Object> release(@RequestBody ReleaseRequest req) {
            return Map.of("released", inventory.release(req.orderId()));
        }

        @GetMapping("/api/state")
        public Map<String, Object> state() {
            return Map.of(
                    "stock", jdbc.queryForList("select * from stock order by item"),
                    "reservations", jdbc.queryForList(
                            "select order_id, item, qty, status, via, to_char(updated_at, 'HH24:MI:SS') as at "
                                    + "from reservation order by updated_at desc limit 15"),
                    "duplicatesSkipped", consumer.duplicates().get());
        }

        @PostMapping("/api/reset")
        public Map<String, Object> reset() {
            jdbc.update("truncate reservation, processed_event");
            jdbc.update("update stock set reserved = 0, available = case item "
                    + "when 'racket' then 10 when 'balls' then 50 when 'shoes' then 5 else available end");
            admin.purgeQueue(QUEUE, false);
            admin.purgeQueue(QUEUE + ".dlq", false);
            consumer.duplicates().set(0);
            return Map.of("ok", true);
        }
    }

    /** Асинхронная часть саги на стороне склада. */
    @Service
    static class Consumer {
        private static final Logger log = LoggerFactory.getLogger(Consumer.class);
        private final AtomicInteger duplicates = new AtomicInteger();

        /** Через метод, а не поле: бин обёрнут транзакционным прокси, поля прокси пустые. */
        public AtomicInteger duplicates() {
            return duplicates;
        }

        private final Inventory inventory;
        private final Idempotency idempotency;
        private final EventBus bus;
        private final Chaos chaos;

        Consumer(Inventory inventory, Idempotency idempotency, EventBus bus, Chaos chaos) {
            this.inventory = inventory;
            this.idempotency = idempotency;
            this.bus = bus;
            this.chaos = chaos;
        }

        @RabbitListener(queues = QUEUE)
        @Transactional
        public void onRabbit(LabEvent event, @Header(AmqpHeaders.RECEIVED_ROUTING_KEY) String key) {
            handle(event, key, EventBus.RABBIT);
        }

        /** В Kafka тип события = имя топика, ключ записи = orderId. */
        @KafkaListener(topics = "#{'${lab.topics}'.split(',')}")
        @Transactional
        public void onKafka(ConsumerRecord<String, LabEvent> record) {
            handle(record.value(), record.topic(), EventBus.KAFKA);
        }

        /*
         * Одна транзакция на: отметку «событие обработано» + изменение склада.
         * Если упадём посередине — откатится всё, брокер доставит сообщение повторно.
         * (Публикация ответа внутри транзакции — упрощение: в проде для этого outbox, как в order-service.)
         */
        private void handle(LabEvent event, String key, String transport) {
            chaos.apply("consumer " + key);
            if (!idempotency.firstTime(event.eventId())) {
                duplicates.incrementAndGet();
                log.warn("Дубль события {} ({}) — пропускаю", event.eventId(), key);
                return;
            }
            switch (key) {
                case Topics.ORDER_CREATED -> {
                    String status = inventory.reserve(event.orderId(), event.item(), event.qty(), transport);
                    if (status.equals("RESERVED")) {
                        bus.publish(transport, Topics.INVENTORY_RESERVED, LabEvent.of(Topics.INVENTORY_RESERVED,
                                event.orderId(), event.item(), event.qty(), event.amount(), null));
                    } else {
                        bus.publish(transport, Topics.INVENTORY_REJECTED, LabEvent.of(Topics.INVENTORY_REJECTED,
                                event.orderId(), event.item(), event.qty(), event.amount(),
                                "Недостаточно товара '" + event.item() + "'"));
                    }
                }
                case Topics.PAYMENT_FAILED -> inventory.release(event.orderId());
                default -> log.info("Неизвестный ключ {}", key);
            }
        }
    }
}
