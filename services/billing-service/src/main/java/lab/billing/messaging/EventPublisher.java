package lab.billing.messaging;

/**
 * Отправка события в брокер. Реализации: {@link lab.billing.messaging.rabbit.RabbitEventPublisher},
 * {@link lab.billing.messaging.kafka.KafkaEventPublisher}.
 */
public interface EventPublisher {

    Transport transport();

    /** Сериализовать событие в JSON, отправить и дождаться подтверждения брокера. Ключ записи Kafka = orderId. */
    void publish(String eventType, long orderId, Object event);
}
