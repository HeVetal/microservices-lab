package lab.common;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;

import java.util.ArrayList;
import java.util.List;

/**
 * Топология брокера.
 *
 * <pre>
 *  издатель --(routing key)--> [lab.events: topic] --> очередь сервиса --> слушатель
 *                                                         | (после 3 неудачных попыток)
 *                                                         v
 *                                                  [lab.dlx] --> <очередь>.dlq  (мёртвые письма)
 * </pre>
 * Издатель не знает, кто подписан. Каждый сервис сам объявляет свою очередь и нужные ему ключи.
 */
public final class Topics {
    public static final String EXCHANGE = "lab.events";
    public static final String DLX = "lab.dlx";

    public static final String ORDER_CREATED = "order.created";
    public static final String INVENTORY_RESERVED = "inventory.reserved";
    public static final String INVENTORY_REJECTED = "inventory.rejected";
    public static final String PAYMENT_COMPLETED = "payment.completed";
    public static final String PAYMENT_FAILED = "payment.failed";

    /** В Kafka каждый тип события — отдельный топик с тем же именем. */
    public static final List<String> ALL = List.of(
            ORDER_CREATED, INVENTORY_RESERVED, INVENTORY_REJECTED, PAYMENT_COMPLETED, PAYMENT_FAILED);

    private Topics() {
    }

    /** Очередь сервиса + её DLQ + привязки к нужным routing key. */
    public static Declarables queueWithDlq(String queueName, String... routingKeys) {
        TopicExchange exchange = new TopicExchange(EXCHANGE);
        TopicExchange dlx = new TopicExchange(DLX);
        Queue queue = QueueBuilder.durable(queueName)
                .deadLetterExchange(DLX)
                .deadLetterRoutingKey(queueName)
                .build();
        Queue dlq = QueueBuilder.durable(queueName + ".dlq").build();

        List<Declarable> all = new ArrayList<>(List.of(exchange, dlx, queue, dlq,
                BindingBuilder.bind(dlq).to(dlx).with(queueName)));
        for (String key : routingKeys) {
            Binding binding = BindingBuilder.bind(queue).to(exchange).with(key);
            all.add(binding);
        }
        return new Declarables(all);
    }
}
