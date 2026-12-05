package lab.platform.chaos;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Хаос-инжектор: позволяет из панели сделать сервис медленным, нестабильным или «упавшим».
 * <ul>
 *   <li>latencyMs — задержка перед каждой обработкой (HTTP и сообщения из брокера);</li>
 *   <li>failureRate — доля запросов/сообщений, которые падают с ошибкой (0..1);</li>
 *   <li>down — HTTP отвечает 503, а слушатели брокеров остановлены (сообщения копятся в очереди, растёт lag).</li>
 * </ul>
 */
public class Chaos {
    private static final Logger log = LoggerFactory.getLogger(Chaos.class);

    private final ObjectProvider<RabbitListenerEndpointRegistry> rabbitListeners;
    private final ObjectProvider<KafkaListenerEndpointRegistry> kafkaListeners;
    private volatile Settings settings = new Settings(0, 0, false);

    public Chaos(ObjectProvider<RabbitListenerEndpointRegistry> rabbitListeners,
                 ObjectProvider<KafkaListenerEndpointRegistry> kafkaListeners) {
        this.rabbitListeners = rabbitListeners;
        this.kafkaListeners = kafkaListeners;
    }

    public record Settings(long latencyMs, double failureRate, boolean down) {
    }

    /** Текущие настройки хаоса. Читают HTTP-фильтр и пульт /lab/chaos. */
    public Settings get() {
        return settings;
    }

    /**
     * Новые настройки из панели. При переключении down останавливает или запускает
     * контейнеры слушателей RabbitMQ и Kafka, если они есть в сервисе.
     */
    public Settings set(Settings next) {
        Settings prev = settings;
        settings = next;
        if (prev.down() != next.down()) {
            rabbitListeners.ifAvailable(registry -> {
                if (next.down()) {
                    registry.stop();
                } else {
                    registry.start();
                }
            });
            // Kafka: остановленный потребитель выходит из consumer group, записи копятся в топике (растёт lag)
            kafkaListeners.ifAvailable(registry -> {
                if (next.down()) {
                    registry.stop();
                } else {
                    registry.start();
                }
            });
        }
        log.warn("Хаос изменён: {}", next);
        return next;
    }

    /** Вызывается перед полезной работой. Может «уснуть» и/или бросить исключение. */
    public void apply(String where) {
        Settings s = settings;
        if (s.latencyMs() > 0) {
            try {
                Thread.sleep(s.latencyMs());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (s.failureRate() > 0 && ThreadLocalRandom.current().nextDouble() < s.failureRate()) {
            throw new ChaosException("Хаос: случайный сбой в " + where);
        }
    }

    public static class ChaosException extends RuntimeException {
        public ChaosException(String message) {
            super(message);
        }
    }
}
