package lab.order.messaging;

/**
 * Отправка события в брокер. Реализации: {@link lab.order.messaging.rabbit.RabbitEventPublisher},
 * {@link lab.order.messaging.kafka.KafkaEventPublisher}. Чтобы добавить третий брокер, достаточно новой реализации.
 */
public interface EventPublisher {

    /** Какой брокер обслуживает реализация. По нему {@link lab.order.outbox.OutboxRelay} выбирает, куда отправлять. */
    Transport transport();

    /**
     * Отправить готовый JSON и дождаться подтверждения брокера. Если брокер не подтвердил — исключение.
     *
     * @param eventType тип события: routing key в RabbitMQ и имя топика в Kafka
     * @param key       ключ записи Kafka (orderId)
     */
    void publish(String eventType, String key, String json);
}
