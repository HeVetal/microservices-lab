package lab.inventory.messaging.rabbit;

import com.fasterxml.jackson.databind.ObjectMapper;
import lab.inventory.events.EventTypes;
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
 * Топология RabbitMQ со стороны inventory-service: по очереди (и DLQ) на каждое событие, которое слушаем.
 * Схема — в RabbitConfig order-service, она одинаковая у всех сервисов.
 */
@Configuration
public class RabbitConfig {
    public static final String EXCHANGE = "lab.events";
    public static final String DLX = "lab.dlx";

    public static final String ORDER_CREATED_QUEUE = "inventory-service." + EventTypes.ORDER_CREATED;
    public static final String PAYMENT_FAILED_QUEUE = "inventory-service." + EventTypes.PAYMENT_FAILED;

    /** Обменники lab.events и lab.dlx и очереди order.created и payment.failed с их DLQ. RabbitAdmin объявляет их при старте. */
    @Bean
    public Declarables inventoryQueues() {
        TopicExchange exchange = new TopicExchange(EXCHANGE);
        TopicExchange dlx = new TopicExchange(DLX);
        List<Declarable> all = new ArrayList<>(List.of(exchange, dlx));
        all.addAll(queueWithDlq(exchange, dlx, ORDER_CREATED_QUEUE, EventTypes.ORDER_CREATED));
        all.addAll(queueWithDlq(exchange, dlx, PAYMENT_FAILED_QUEUE, EventTypes.PAYMENT_FAILED));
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
