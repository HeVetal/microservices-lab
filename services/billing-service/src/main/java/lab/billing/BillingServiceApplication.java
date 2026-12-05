package lab.billing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * billing-service — списывает деньги с единственного счёта «customer» (баланс 1000).
 * Синхронно — POST /api/charge, асинхронно — слушает inventory.reserved и публикует
 * payment.completed или payment.failed.
 * <pre>
 *  api/        HTTP API оплаты (/api/charge)
 *  domain/     списание — вся бизнес-логика биллинга
 *  events/     контракт: какие события сервис слушает и какие публикует
 *  messaging/  шаг саги биллинга ({@code BillingSaga}) и инфраструктура брокеров: rabbit/ и kafka/
 *  labtools/   служебное для панели стенда (/lab/**): состояние базы, сброс
 * </pre>
 */
@SpringBootApplication
public class BillingServiceApplication {
    /** Запуск Spring Boot: HTTP API оплаты и слушатели RabbitMQ и Kafka. */
    public static void main(String[] args) {
        SpringApplication.run(BillingServiceApplication.class, args);
    }
}
