package lab.console.rabbit;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.Map;

/**
 * RabbitMQ: переотправка из DLQ и очистка очередей.
 * <p>
 * У каждой очереди сервиса своя DLQ: &lt;очередь&gt;.dlq. Переотправляем прямо в исходную очередь через
 * default exchange (routing key = имя очереди), поэтому сообщение получит только тот сервис, у которого
 * обработка упала, а не все подписчики события. Заголовки сохраняются, вместе с ними и trace-context.
 */
@Component
public class RabbitTools {
    private final RabbitTemplate rabbit;
    private final AmqpAdmin admin;
    private final RestClient management;

    public RabbitTools(RabbitTemplate rabbit, AmqpAdmin admin, RestClient.Builder builder,
                       @Value("${lab.rabbit-management.url}") String url,
                       @Value("${lab.rabbit-management.user}") String user,
                       @Value("${lab.rabbit-management.password}") String password) {
        this.rabbit = rabbit;
        this.admin = admin;
        this.management = builder.baseUrl(url).defaultHeaders(h -> h.setBasicAuth(user, password)).build();
    }

    /**
     * Забрать все сообщения из DLQ и отправить через default exchange прямо в исходную очередь
     * (имя DLQ без «.dlq»). Возвращает, сколько сообщений переотправлено.
     */
    public int replayDlq(String dlq) {
        if (!dlq.endsWith(".dlq")) {
            throw new IllegalArgumentException("Ожидается имя DLQ (*.dlq): " + dlq);
        }
        String target = dlq.substring(0, dlq.length() - ".dlq".length());
        int replayed = 0;
        Message message;
        while ((message = rabbit.receive(dlq)) != null) {
            rabbit.send("", target, message);
            replayed++;
        }
        return replayed;
    }

    /**
     * Очистить все очереди, кроме служебных amq.*. Список очередей берём из HTTP API консоли RabbitMQ:
     * по AMQP его не получить. Вызывает POST /api/reset. Возвращает число очищенных очередей.
     */
    public int purgeAll() {
        List<Map<String, Object>> queues = management.get().uri("/api/queues?columns=name").retrieve()
                .body(new org.springframework.core.ParameterizedTypeReference<>() {
                });
        int purged = 0;
        for (Map<String, Object> q : queues == null ? List.<Map<String, Object>>of() : queues) {
            String name = String.valueOf(q.get("name"));
            if (!name.startsWith("amq.")) {
                admin.purgeQueue(name, false);
                purged++;
            }
        }
        return purged;
    }
}
