package lab.common;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Публикация события в выбранный брокер. Сервисы отвечают тем же транспортом, которым получили событие,
 * поэтому сага целиком идёт либо через RabbitMQ, либо через Kafka.
 */
@Component
public class EventBus {
    public static final String RABBIT = "RABBIT";
    public static final String KAFKA = "KAFKA";

    private final RabbitTemplate rabbit;
    private final KafkaTemplate<String, Object> kafka;

    public EventBus(RabbitTemplate rabbit, KafkaTemplate<String, Object> kafka) {
        this.rabbit = rabbit;
        this.kafka = kafka;
    }

    /**
     * Ждём подтверждения от брокера: для RabbitMQ — publisher confirm, для Kafka — ack лидера партиции (acks=all).
     * Ключ записи Kafka = orderId: все события одного заказа попадают в одну партицию и идут строго по порядку.
     */
    public void publish(String transport, String key, LabEvent event) {
        if (KAFKA.equals(transport)) {
            try {
                kafka.send(key, String.valueOf(event.orderId()), event).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (ExecutionException | TimeoutException e) {
                throw new IllegalStateException("Kafka не подтвердила запись: " + e.getMessage(), e);
            }
        } else {
            rabbit.invoke(ops -> {
                ops.convertAndSend(Topics.EXCHANGE, key, event);
                ops.waitForConfirmsOrDie(3000);
                return true;
            });
        }
    }
}
