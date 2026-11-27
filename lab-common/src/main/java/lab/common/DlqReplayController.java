package lab.common;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * «Разбор завалов»: забрать всё из DLQ (RabbitMQ) и DLT (Kafka) сервиса и опубликовать заново.
 * RabbitMQ: исходный routing key брокер сохранил в заголовке x-death.
 * Kafka: DLT называется &lt;топик&gt;.DLT, исходный топик получаем отрезанием суффикса.
 * Если событие при этом получат и другие подписчики — не страшно, они идемпотентны.
 */
@RestController
public class DlqReplayController {
    private final RabbitTemplate rabbit;
    private final KafkaSetup.KafkaTools kafka;
    private final String queue;
    private final String app;
    private final List<String> topics;

    public DlqReplayController(RabbitTemplate rabbit, KafkaSetup.KafkaTools kafka,
                               @Value("${lab.queue}") String queue,
                               @Value("${spring.application.name}") String app,
                               @Value("${lab.topics}") List<String> topics) {
        this.rabbit = rabbit;
        this.kafka = kafka;
        this.queue = queue;
        this.app = app;
        this.topics = topics;
    }

    @PostMapping("/api/dlq/replay")
    public Map<String, Object> replay() {
        int replayed = 0;
        Message message;
        while ((message = rabbit.receive(queue + ".dlq")) != null) {
            List<Map<String, ?>> deaths = message.getMessageProperties().getXDeathHeader();
            String key = message.getMessageProperties().getReceivedRoutingKey();
            if (deaths != null && !deaths.isEmpty() && deaths.get(0).get("routing-keys") instanceof List<?> keys
                    && !keys.isEmpty()) {
                key = String.valueOf(keys.get(0));
            }
            rabbit.send(Topics.EXCHANGE, key, message);
            replayed++;
        }
        return Map.of("rabbit", replayed, "kafka", kafka.replayDlt(app, topics));
    }
}
