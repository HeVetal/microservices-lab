package lab.order.messaging.rabbit;

import com.fasterxml.jackson.databind.ObjectMapper;
import lab.order.events.EventTypes;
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
 * Топология RabbitMQ со стороны order-service.
 * <pre>
 *  издатель --(routing key = тип события)--> [lab.events: topic] --> очередь «сервис.событие» --> слушатель
 *                                                                        | после 3 неудачных попыток
 *                                                                        v
 *                                                           [lab.dlx] --> «очередь».dlq  (мёртвые письма)
 * </pre>
 * Издатель не знает, кто подписан. Каждый сервис сам объявляет свои очереди: по одной на каждое событие,
 * которое он слушает. Так у каждого события свой слушатель и своя DLQ — как топики в Kafka.
 */
@Configuration
public class RabbitConfig {
    public static final String EXCHANGE = "lab.events";
    public static final String DLX = "lab.dlx";

    public static final String INVENTORY_REJECTED_QUEUE = "order-service." + EventTypes.INVENTORY_REJECTED;
    public static final String PAYMENT_COMPLETED_QUEUE = "order-service." + EventTypes.PAYMENT_COMPLETED;
    public static final String PAYMENT_FAILED_QUEUE = "order-service." + EventTypes.PAYMENT_FAILED;

    /** Обменники lab.events и lab.dlx и очереди order-service с их DLQ. RabbitAdmin объявляет их при старте. */
    @Bean
    public Declarables orderQueues() {
        TopicExchange exchange = new TopicExchange(EXCHANGE);
        TopicExchange dlx = new TopicExchange(DLX);
        List<Declarable> all = new ArrayList<>(List.of(exchange, dlx));
        all.addAll(queueWithDlq(exchange, dlx, INVENTORY_REJECTED_QUEUE, EventTypes.INVENTORY_REJECTED));
        all.addAll(queueWithDlq(exchange, dlx, PAYMENT_COMPLETED_QUEUE, EventTypes.PAYMENT_COMPLETED));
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
