package lab.inventory.messaging.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import lab.inventory.events.EventTypes;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.kafka.support.converter.StringJsonMessageConverter;
import org.springframework.util.backoff.FixedBackOff;

/** Kafka со стороны inventory-service: топики, которые слушаем (+ DLT) и в которые публикуем. */
@Configuration
public class KafkaConfig {
    static final int PARTITIONS = 3;

    /** Топики, которые KafkaAdmin создаст при старте, если их нет: входящие order.created и payment.failed (с DLT) и исходящие. */
    @Bean
    public KafkaAdmin.NewTopics inventoryTopics() {
        return new KafkaAdmin.NewTopics(
                topic(EventTypes.ORDER_CREATED), topic(EventTypes.ORDER_CREATED + ".DLT"),     // слушаем
                topic(EventTypes.PAYMENT_FAILED), topic(EventTypes.PAYMENT_FAILED + ".DLT"),
                topic(EventTypes.INVENTORY_RESERVED), topic(EventTypes.INVENTORY_REJECTED));    // публикуем
    }

    /** Описание топика: 3 партиции, 1 реплика (у стенда один брокер). */
    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(PARTITIONS).replicas(1).build();
    }

    /** 3 попытки (через 0.5 с), потом запись уходит в &lt;топик&gt;.DLT. Пока идут повторы, партиция стоит. */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(500L, 2L));
    }

    /** Значение записи — JSON-строка. Класс события определяется по параметру метода-слушателя. */
    @Bean
    public RecordMessageConverter kafkaJsonConverter(ObjectMapper mapper) {
        return new StringJsonMessageConverter(mapper);
    }
}
