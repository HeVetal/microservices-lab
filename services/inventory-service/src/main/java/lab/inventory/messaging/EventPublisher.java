package lab.inventory.messaging;

/**
 * Отправка события в брокер. Реализации: {@link lab.inventory.messaging.rabbit.RabbitEventPublisher},
 * {@link lab.inventory.messaging.kafka.KafkaEventPublisher}.
 */
public interface EventPublisher {

    Transport transport();

    /** Сериализовать событие в JSON, отправить и дождаться подтверждения брокера. Ключ записи Kafka = orderId. */
    void publish(String eventType, long orderId, Object event);
}
