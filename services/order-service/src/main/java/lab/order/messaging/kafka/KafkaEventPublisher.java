package lab.order.messaging.kafka;

import lab.order.messaging.EventPublisher;
import lab.order.messaging.Transport;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Публикация в топик с именем события. Ждём подтверждения лидера партиции (acks=all).
 * Ключ записи = orderId: все события одного заказа попадают в одну партицию и идут строго по порядку.
 */
@Component
public class KafkaEventPublisher implements EventPublisher {
    private final KafkaTemplate<String, String> kafka;

    public KafkaEventPublisher(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    /** Эта реализация обслуживает KAFKA-события outbox. */
    @Override
    public Transport transport() {
        return Transport.KAFKA;
    }

    /** Отправить JSON в топик {@code eventType} с ключом orderId и ждать подтверждения до 5 с. Вызывает OutboxRelay. */
    @Override
    public void publish(String eventType, String key, String json) {
        try {
            kafka.send(eventType, key, json).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Kafka не подтвердила запись: " + e.getMessage(), e);
        }
    }
}
