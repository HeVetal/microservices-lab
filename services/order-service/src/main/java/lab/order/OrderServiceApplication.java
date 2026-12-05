package lab.order;

import io.micrometer.observation.ObservationPredicate;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * order-service — точка входа. Заказ можно провести двумя способами:
 * <ul>
 *   <li>синхронно: order → HTTP → inventory → HTTP → billing, клиент ждёт всю цепочку;</li>
 *   <li>асинхронно: заказ + событие в outbox, клиент сразу получает 202, дальше сага через RabbitMQ или Kafka.</li>
 * </ul>
 * Карта пакетов:
 * <pre>
 *  api/        HTTP API заказов (/api/orders/**)
 *  domain/     цены и расчёт суммы
 *  sync/       синхронная цепочка: таймауты, Retry, Circuit Breaker, компенсация
 *  async/      асинхронный заказ и реакция на итоговые события саги
 *  outbox/     transactional outbox и relay в брокеры
 *  events/     контракт: какие события сервис публикует и какие принимает
 *  messaging/  инфраструктура брокеров: rabbit/ и kafka/ — топология, слушатели, публикация
 *  labtools/   служебное для панели стенда (/lab/**): состояние базы, сброс, «дубль» события
 * </pre>
 */
@SpringBootApplication
@EnableScheduling
public class OrderServiceApplication {

    /** Запуск Spring Boot: поднимает HTTP API, слушателей RabbitMQ и Kafka и планировщик outbox relay. */
    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }

    /** Тики планировщика (outbox relay раз в 300 мс) не трассируем — иначе Jaeger утонет в пустых трассах. */
    @Bean
    public ObservationPredicate skipScheduledTicks() {
        return (name, ctx) -> !name.startsWith("tasks.scheduled");
    }
}
