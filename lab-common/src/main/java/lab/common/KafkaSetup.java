package lab.common;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Kafka: топики, обработка ошибок и «рентген» (offset'ы, lag, чтение истории).
 *
 * <pre>
 *  топик order.created          партиция 0: [0][1][2][3]...      ← запись = (key=orderId, value=событие)
 *                               партиция 1: [0][1]...
 *                               партиция 2: [0][1][2]...
 *  consumer group inventory-service: «прочитал партицию 0 до offset 3, партицию 1 до 2...»
 *  lag = последний offset - закоммиченный offset = сколько записей группа ещё не обработала
 * </pre>
 * Записи из топика не удаляются после чтения (живут по retention), поэтому новый потребитель
 * может прочитать всю историю с offset 0.
 */
@Configuration
public class KafkaSetup {
    static final int PARTITIONS = 3;
    static final List<String> GROUPS = List.of("order-service", "inventory-service", "billing-service",
            // группы, которые запоминают, что из DLT уже переотправлено
            "order-service-dlt-replay", "inventory-service-dlt-replay", "billing-service-dlt-replay");

    /** Топики событий и их DLT (dead letter topic) — по 3 партиции. */
    @Bean
    public KafkaAdmin.NewTopics labTopics() {
        List<NewTopic> topics = new ArrayList<>();
        for (String t : Topics.ALL) {
            topics.add(TopicBuilder.name(t).partitions(PARTITIONS).replicas(1).build());
            topics.add(TopicBuilder.name(t + ".DLT").partitions(PARTITIONS).replicas(1).build());
        }
        return new KafkaAdmin.NewTopics(topics.toArray(NewTopic[]::new));
    }

    /**
     * 3 попытки (через 0.5 с), потом запись уходит в &lt;топик&gt;.DLT в ту же партицию.
     * Важно: пока идут повторы, партиция стоит — следующие записи за «ядовитой» ждут.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> template) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(500L, 2L));
    }

    @Bean(destroyMethod = "close")
    public AdminClient kafkaAdminClient(KafkaAdmin admin) {
        return AdminClient.create(admin.getConfigurationProperties());
    }

    @Component
    public static class KafkaTools {
        private final AdminClient admin;
        private final ConsumerFactory<String, Object> consumers;
        private final KafkaTemplate<String, Object> kafka;

        public KafkaTools(AdminClient admin, ConsumerFactory<String, Object> consumers,
                          KafkaTemplate<String, Object> kafka) {
            this.admin = admin;
            this.consumers = consumers;
            this.kafka = kafka;
        }

        /** Для каждого топика: offset'ы по партициям и lag каждой consumer group. */
        public List<Map<String, Object>> inspect() throws Exception {
            List<String> names = new ArrayList<>();
            Topics.ALL.forEach(t -> {
                names.add(t);
                names.add(t + ".DLT");
            });
            Map<String, TopicDescription> described = admin.describeTopics(names).allTopicNames().get(3, TimeUnit.SECONDS);
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            described.values().forEach(d -> d.partitions().forEach(p ->
                    request.put(new TopicPartition(d.name(), p.partition()), OffsetSpec.latest())));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                    admin.listOffsets(request).all().get(3, TimeUnit.SECONDS);

            Map<String, Map<TopicPartition, OffsetAndMetadata>> committed = new LinkedHashMap<>();
            for (String group : GROUPS) {
                committed.put(group, admin.listConsumerGroupOffsets(group)
                        .partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS));
            }

            List<Map<String, Object>> rows = new ArrayList<>();
            for (String name : names) {
                List<TopicPartition> parts = ends.keySet().stream().filter(tp -> tp.topic().equals(name))
                        .sorted(Comparator.comparingInt(TopicPartition::partition)).toList();
                List<Long> partitionEnds = parts.stream().map(tp -> ends.get(tp).offset()).toList();
                Map<String, Long> lag = new LinkedHashMap<>();
                committed.forEach((group, offsets) -> {
                    if (parts.stream().anyMatch(offsets::containsKey)) {
                        lag.put(group, parts.stream().mapToLong(tp -> {
                            OffsetAndMetadata c = offsets.get(tp);
                            return ends.get(tp).offset() - (c == null ? 0 : c.offset());
                        }).sum());
                    }
                });
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("topic", name);
                row.put("partitions", partitionEnds);
                row.put("records", partitionEnds.stream().mapToLong(Long::longValue).sum());
                row.put("lag", lag);
                rows.add(row);
            }
            return rows;
        }

        /**
         * Новый потребитель без consumer group читает ВСЕ топики с offset 0.
         * В RabbitMQ так нельзя: подтверждённое сообщение из очереди удаляется навсегда.
         */
        public List<Map<String, Object>> history() {
            List<Map<String, Object>> events = new ArrayList<>();
            try (Consumer<String, Object> consumer = consumers.createConsumer("lab-history", "history", null, noCommit())) {
                List<TopicPartition> parts = partitions(consumer, Topics.ALL);
                consumer.assign(parts);
                consumer.seekToBeginning(parts);
                pollAll(consumer, record -> {
                    Map<String, Object> e = new LinkedHashMap<>();
                    e.put("topic", record.topic());
                    e.put("partition", record.partition());
                    e.put("offset", record.offset());
                    e.put("key", record.key());
                    e.put("at", Instant.ofEpochMilli(record.timestamp()).toString().substring(11, 23));
                    e.put("ts", record.timestamp());
                    if (record.value() instanceof LabEvent ev) {
                        e.put("orderId", ev.orderId());
                        e.put("eventId", ev.eventId().substring(0, 8));
                    }
                    events.add(e);
                });
            }
            events.sort(Comparator.comparing(e -> (Long) e.get("ts")));
            return events;
        }

        /** Переотправить из DLT в исходные топики; прогресс запоминается в группе &lt;сервис&gt;-dlt-replay. */
        public int replayDlt(String group, List<String> topics) {
            int[] replayed = {0};
            try (Consumer<String, Object> consumer = consumers.createConsumer(group + "-dlt-replay", "dlt", null, noCommit())) {
                List<TopicPartition> parts = partitions(consumer, topics.stream().map(t -> t + ".DLT").toList());
                consumer.assign(parts);
                Map<TopicPartition, OffsetAndMetadata> done = consumer.committed(Set.copyOf(parts));
                for (TopicPartition tp : parts) {
                    OffsetAndMetadata c = done.get(tp);
                    if (c == null) {
                        consumer.seekToBeginning(List.of(tp));
                    } else {
                        consumer.seek(tp, c.offset());
                    }
                }
                pollAll(consumer, record -> {
                    try {
                        kafka.send(record.topic().replace(".DLT", ""), record.key(), record.value()).get(5, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                    replayed[0]++;
                });
                consumer.commitSync();
            }
            return replayed[0];
        }

        /** Для «сброса» стенда: удалить все записи до текущего конца (offset'ы при этом продолжают расти). */
        public void purge() throws Exception {
            List<String> names = new ArrayList<>();
            Topics.ALL.forEach(t -> {
                names.add(t);
                names.add(t + ".DLT");
            });
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            admin.describeTopics(names).allTopicNames().get(3, TimeUnit.SECONDS).values().forEach(d ->
                    d.partitions().forEach(p -> request.put(new TopicPartition(d.name(), p.partition()), OffsetSpec.latest())));
            Map<TopicPartition, RecordsToDelete> delete = new HashMap<>();
            admin.listOffsets(request).all().get(3, TimeUnit.SECONDS).forEach((tp, info) ->
                    delete.put(tp, RecordsToDelete.beforeOffset(info.offset())));
            admin.deleteRecords(delete).all().get(5, TimeUnit.SECONDS);
        }

        private static Properties noCommit() {
            Properties p = new Properties();
            p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            return p;
        }

        private static List<TopicPartition> partitions(Consumer<?, ?> consumer, List<String> topics) {
            return topics.stream().flatMap(t -> consumer.partitionsFor(t).stream())
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .collect(Collectors.toList());
        }

        /** Читаем, пока два опроса подряд не вернут пусто. */
        private static void pollAll(Consumer<String, Object> consumer,
                                    java.util.function.Consumer<ConsumerRecord<String, Object>> action) {
            int empty = 0;
            long deadline = System.currentTimeMillis() + 8000;
            while (empty < 2 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, Object> records = consumer.poll(Duration.ofMillis(400));
                if (records.isEmpty()) {
                    empty++;
                } else {
                    empty = 0;
                    records.forEach(action);
                }
            }
        }
    }

    /** Под /api/state — не трассируется и не ломается хаосом. */
    @RestController
    public static class KafkaStateController {
        private final KafkaTools tools;

        public KafkaStateController(KafkaTools tools) {
            this.tools = tools;
        }

        @GetMapping("/api/state/kafka")
        public Map<String, Object> state() {
            try {
                return Map.of("topics", tools.inspect());
            } catch (Exception e) {
                return Map.of("error", "Kafka недоступна: " + e.getClass().getSimpleName());
            }
        }

        @GetMapping("/api/state/kafka/history")
        public Map<String, Object> history() {
            return Map.of("events", tools.history());
        }
    }
}
