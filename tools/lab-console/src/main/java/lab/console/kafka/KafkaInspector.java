package lab.console.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Kafka «рентгеном»: что лежит в топиках и насколько отстали consumer group'ы.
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
@Component
public class KafkaInspector {
    /** Группа, которая запоминает, что из DLT уже переотправлено. DLT — тоже лог: записи в нём остаются. */
    static final String REPLAY_GROUP = "lab-console.dlt-replay";

    private final AdminClient admin;
    private final DefaultKafkaConsumerFactory<String, String> consumers;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;

    public KafkaInspector(KafkaAdmin kafkaAdmin, KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        Map<String, Object> config = kafkaAdmin.getConfigurationProperties();
        this.admin = AdminClient.create(config);
        Map<String, Object> consumerConfig = new HashMap<>();
        consumerConfig.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.get("bootstrap.servers"));
        consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        this.consumers = new DefaultKafkaConsumerFactory<>(consumerConfig, new StringDeserializer(), new StringDeserializer());
        this.kafka = kafka;
        this.mapper = mapper;
    }

    /** Для каждого топика: offset'ы по партициям, сколько записей лежит и lag каждой consumer group. */
    public List<Map<String, Object>> topics() throws Exception {
        List<String> names = admin.listTopics().names().get(3, TimeUnit.SECONDS).stream().sorted().toList();
        Map<String, TopicDescription> described = admin.describeTopics(names).allTopicNames().get(3, TimeUnit.SECONDS);
        List<TopicPartition> all = new ArrayList<>();
        described.values().forEach(d -> d.partitions().forEach(p -> all.add(new TopicPartition(d.name(), p.partition()))));
        Map<TopicPartition, Long> ends = offsets(all, OffsetSpec.latest());
        Map<TopicPartition, Long> starts = offsets(all, OffsetSpec.earliest());   // после очистки начало сдвигается

        Map<String, Map<TopicPartition, OffsetAndMetadata>> committed = new LinkedHashMap<>();
        for (ConsumerGroupListing group : admin.listConsumerGroups().all().get(3, TimeUnit.SECONDS)) {
            committed.put(group.groupId(), admin.listConsumerGroupOffsets(group.groupId())
                    .partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS));
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        for (String name : names) {
            List<TopicPartition> parts = all.stream().filter(tp -> tp.topic().equals(name))
                    .sorted(Comparator.comparingInt(TopicPartition::partition)).toList();
            Map<String, Long> lag = new LinkedHashMap<>();
            committed.forEach((group, offsets) -> {
                if (!group.equals(REPLAY_GROUP) && parts.stream().anyMatch(offsets::containsKey)) {
                    lag.put(group, unread(parts, offsets, starts, ends));
                }
            });
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", name);
            row.put("partitions", parts.stream().map(ends::get).toList());
            row.put("records", parts.stream().mapToLong(tp -> ends.get(tp) - starts.get(tp)).sum());
            row.put("lag", lag);
            if (name.endsWith(".DLT")) {
                row.put("pending", unread(parts, committed.getOrDefault(REPLAY_GROUP, Map.of()), starts, ends));
            }
            rows.add(row);
        }
        return rows;
    }

    /** Сколько записей группа ещё не прочитала: от её offset'а (или начала лога) до конца. */
    private static long unread(List<TopicPartition> parts, Map<TopicPartition, OffsetAndMetadata> offsets,
                               Map<TopicPartition, Long> starts, Map<TopicPartition, Long> ends) {
        return parts.stream().mapToLong(tp -> {
            OffsetAndMetadata c = offsets.get(tp);
            long from = Math.max(starts.get(tp), c == null ? 0 : c.offset());
            return ends.get(tp) - from;
        }).sum();
    }

    /**
     * Новый потребитель без consumer group читает все топики событий с offset 0.
     * В RabbitMQ так нельзя: подтверждённое сообщение из очереди удаляется навсегда.
     */
    public List<Map<String, Object>> history() {
        List<Map<String, Object>> events = new ArrayList<>();
        try (Consumer<String, String> consumer = consumers.createConsumer("lab-console.history", "history")) {
            List<String> topics = consumer.listTopics().keySet().stream()
                    .filter(t -> !t.startsWith("__") && !t.endsWith(".DLT")).toList();
            List<TopicPartition> parts = partitions(consumer, topics);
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
                JsonNode json = parse(record.value());
                e.put("eventId", json.path("eventId").asText("").substring(0, Math.min(8, json.path("eventId").asText("").length())));
                events.add(e);
            });
        }
        events.sort(Comparator.comparing(e -> (Long) e.get("ts")));
        return events;
    }

    /**
     * Переотправить из DLT в исходный топик (&lt;топик&gt;.DLT → &lt;топик&gt;). Заголовки сохраняются
     * (вместе с ними и trace-context), служебные заголовки DLT отбрасываются. Исходный топик читают все
     * подписанные группы — это не страшно: потребители идемпотентны и дубли пропустят.
     */
    public int replayDlt(String dlt) {
        if (!dlt.endsWith(".DLT")) {
            throw new IllegalArgumentException("Ожидается имя DLT (*.DLT): " + dlt);
        }
        String target = dlt.substring(0, dlt.length() - ".DLT".length());
        int[] replayed = {0};
        try (Consumer<String, String> consumer = consumers.createConsumer(REPLAY_GROUP, "dlt")) {
            List<TopicPartition> parts = partitions(consumer, List.of(dlt));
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
                ProducerRecord<String, String> copy = new ProducerRecord<>(target, record.key(), record.value());
                for (Header h : record.headers()) {
                    if (!h.key().startsWith("kafka_dlt")) {
                        copy.headers().add(h);
                    }
                }
                try {
                    kafka.send(copy).get(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                replayed[0]++;
            });
            consumer.commitSync();
        }
        return replayed[0];
    }

    /** Топик нельзя «очистить», как очередь: удаляем записи до текущего конца, offset'ы продолжают расти. */
    public void purge() throws Exception {
        List<String> names = List.copyOf(admin.listTopics().names().get(3, TimeUnit.SECONDS));
        List<TopicPartition> all = new ArrayList<>();
        admin.describeTopics(names).allTopicNames().get(3, TimeUnit.SECONDS).values().forEach(d ->
                d.partitions().forEach(p -> all.add(new TopicPartition(d.name(), p.partition()))));
        Map<TopicPartition, RecordsToDelete> delete = offsets(all, OffsetSpec.latest()).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> RecordsToDelete.beforeOffset(e.getValue())));
        admin.deleteRecords(delete).all().get(5, TimeUnit.SECONDS);
    }

    /** Offset'ы партиций через AdminClient: начало лога (earliest) или конец (latest), в зависимости от spec. */
    private Map<TopicPartition, Long> offsets(List<TopicPartition> parts, OffsetSpec spec) throws Exception {
        Map<TopicPartition, OffsetSpec> request = parts.stream().collect(Collectors.toMap(Function.identity(), tp -> spec));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> result =
                admin.listOffsets(request).all().get(3, TimeUnit.SECONDS);
        return result.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    /** Значение записи как JSON для истории. Не JSON — пустой объект, чтобы одна битая запись не ломала весь список. */
    private JsonNode parse(String value) {
        try {
            return mapper.readTree(value == null ? "{}" : value);
        } catch (Exception e) {
            return mapper.createObjectNode();
        }
    }

    /** Все партиции перечисленных топиков — чтобы назначить их потребителю вручную, без consumer group. */
    private static List<TopicPartition> partitions(Consumer<?, ?> consumer, List<String> topics) {
        return topics.stream().flatMap(t -> consumer.partitionsFor(t).stream())
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .collect(Collectors.toList());
    }

    /** Читаем, пока два опроса подряд не вернут пусто. */
    private static void pollAll(Consumer<String, String> consumer,
                                java.util.function.Consumer<ConsumerRecord<String, String>> action) {
        int empty = 0;
        long deadline = System.currentTimeMillis() + 8000;
        while (empty < 2 && System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(400));
            if (records.isEmpty()) {
                empty++;
            } else {
                empty = 0;
                records.forEach(action);
            }
        }
    }
}
