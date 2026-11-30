package lab.inventory.messaging.rabbit;

import lab.inventory.messaging.EventPublisher;
import lab.inventory.messaging.Transport;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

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
    public void publish(String eventType, long orderId, Object event) {
        rabbit.invoke(ops -> {
            ops.convertAndSend(RabbitConfig.EXCHANGE, eventType, event); // JSON через Jackson2JsonMessageConverter
            ops.waitForConfirmsOrDie(3000);
            return true;
        });
    }
}
