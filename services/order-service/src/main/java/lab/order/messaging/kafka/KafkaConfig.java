package lab.order.messaging.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import lab.order.events.EventTypes;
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

/**
 * Kafka со стороны order-service: топик на каждый тип события, 3 партиции, ключ записи = orderId.
 * Сервис объявляет топики, которые публикует и слушает, и DLT для тех, что слушает.
 */
@Configuration
public class KafkaConfig {
    static final int PARTITIONS = 3;

    /** Топики, которые создаст KafkaAdmin при старте, если их ещё нет: order.created и итоговые события саги с их DLT. */
    @Bean
    public KafkaAdmin.NewTopics orderTopics() {
        return new KafkaAdmin.NewTopics(
                topic(EventTypes.ORDER_CREATED),                                       // публикуем
                topic(EventTypes.INVENTORY_REJECTED), topic(EventTypes.INVENTORY_REJECTED + ".DLT"),  // слушаем
                topic(EventTypes.PAYMENT_COMPLETED), topic(EventTypes.PAYMENT_COMPLETED + ".DLT"),
                topic(EventTypes.PAYMENT_FAILED), topic(EventTypes.PAYMENT_FAILED + ".DLT"));
    }

    /** Описание топика: 3 партиции, 1 реплика (у стенда один брокер). */
    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(PARTITIONS).replicas(1).build();
    }

    /**
     * 3 попытки (через 0.5 с), потом запись уходит в &lt;топик&gt;.DLT в ту же партицию.
     * Важно: пока идут повторы, партиция стоит — следующие записи за «ядовитой» ждут.
     */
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
