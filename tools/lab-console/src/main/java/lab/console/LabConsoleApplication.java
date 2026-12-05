package lab.console;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Служебный сервис стенда. Не участвует в бизнес-процессе: только смотрит в брокеры и помогает «разбирать завалы».
 * <ul>
 *   <li>{@link lab.console.kafka.KafkaInspector} — топики, offset'ы, lag, история, переотправка из DLT, очистка;</li>
 *   <li>{@link lab.console.rabbit.RabbitTools} — переотправка из DLQ, очистка очередей;</li>
 *   <li>{@link ConsoleController} — HTTP API для панели.</li>
 * </ul>
 * Трассировка здесь намеренно не подключена: при переотправке сообщения сохраняют исходный trace-context,
 * и повторная обработка видна в той же трассе, что и заказ.
 */
@SpringBootApplication
public class LabConsoleApplication {
    /** Запуск Spring Boot: HTTP API для панели, подключения к Kafka и RabbitMQ. */
    public static void main(String[] args) {
        SpringApplication.run(LabConsoleApplication.class, args);
    }
}
