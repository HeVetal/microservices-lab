package lab.inventory.messaging.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lab.inventory.messaging.EventPublisher;
import lab.inventory.messaging.Transport;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Публикация в топик с именем события, ключ = orderId, ждём подтверждения (acks=all). */
@Component
public class KafkaEventPublisher implements EventPublisher {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;

    public KafkaEventPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        this.kafka = kafka;
        this.mapper = mapper;
    }

    /** Эта реализация отвечает через Kafka. */
    @Override
    public Transport transport() {
        return Transport.KAFKA;
    }

    /** Событие → JSON, в топик {@code eventType} с ключом orderId; ждать подтверждения до 5 с. Вызывает сага. */
    @Override
    public void publish(String eventType, long orderId, Object event) {
        try {
            kafka.send(eventType, String.valueOf(orderId), mapper.writeValueAsString(event)).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException | TimeoutException | JsonProcessingException e) {
            throw new IllegalStateException("Kafka не подтвердила запись: " + e.getMessage(), e);
        }
    }
}
