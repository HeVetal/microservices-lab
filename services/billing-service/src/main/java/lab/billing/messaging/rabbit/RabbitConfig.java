package lab.billing.messaging.rabbit;

import com.fasterxml.jackson.databind.ObjectMapper;
import lab.billing.events.EventTypes;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;

/**
 * Топология RabbitMQ со стороны billing-service: по очереди (и DLQ) на каждое событие, которое слушаем.
 * Схема — в RabbitConfig order-service, она одинаковая у всех сервисов.
 */
@Configuration
public class RabbitConfig {
    public static final String EXCHANGE = "lab.events";
    public static final String DLX = "lab.dlx";

    public static final String INVENTORY_RESERVED_QUEUE = "billing-service." + EventTypes.INVENTORY_RESERVED;

    /** Обменники lab.events и lab.dlx и очереди inventory.reserved с их DLQ. RabbitAdmin объявляет их при старте. */
    @Bean
    public Declarables billingQueues() {
        TopicExchange exchange = new TopicExchange(EXCHANGE);
        TopicExchange dlx = new TopicExchange(DLX);
        List<Declarable> all = new ArrayList<>(List.of(exchange, dlx));
        all.addAll(queueWithDlq(exchange, dlx, INVENTORY_RESERVED_QUEUE, EventTypes.INVENTORY_RESERVED));
        return new Declarables(all);
    }

    /**
     * Очередь «сервис.событие», привязанная к lab.events по типу события, и её .dlq.
     * Отвергнутое сообщение RabbitMQ перекладывает через lab.dlx в .dlq.
     */
    private static List<Declarable> queueWithDlq(TopicExchange exchange, TopicExchange dlx, String name, String eventType) {
        Queue queue = QueueBuilder.durable(name).deadLetterExchange(DLX).deadLetterRoutingKey(name).build();
        Queue dlq = QueueBuilder.durable(name + ".dlq").build();
        return List.of(queue, dlq,
                BindingBuilder.bind(queue).to(exchange).with(eventType),
                BindingBuilder.bind(dlq).to(dlx).with(name));
    }

    /**
     * Тело сообщения — JSON. Класс события берём из параметра метода-слушателя, а не из заголовка __TypeId__:
     * у отправителя и получателя разные классы, общий у них только JSON.
     */
    @Bean
    public MessageConverter rabbitJsonConverter(ObjectMapper mapper) {
        Jackson2JsonMessageConverter converter = new Jackson2JsonMessageConverter(mapper);
        converter.setAlwaysConvertToInferredType(true);
        return converter;
    }
}
