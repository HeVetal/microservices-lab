package lab.order.messaging.rabbit;

import lab.order.messaging.EventPublisher;
import lab.order.messaging.Transport;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/** Публикация в exchange lab.events с publisher confirm: ждём, что брокер принял сообщение. */
@Component
public class RabbitEventPublisher implements EventPublisher {
    private final RabbitTemplate rabbit;

    public RabbitEventPublisher(RabbitTemplate rabbit) {
        this.rabbit = rabbit;
    }

    @Override
    public Transport transport() {
        return Transport.RABBIT;
    }

    @Override
    public void publish(String eventType, String key, String json) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        Message message = new Message(json.getBytes(StandardCharsets.UTF_8), props);
        rabbit.invoke(ops -> {
            ops.send(RabbitConfig.EXCHANGE, eventType, message);
            ops.waitForConfirmsOrDie(3000);
            return true;
        });
    }
}
