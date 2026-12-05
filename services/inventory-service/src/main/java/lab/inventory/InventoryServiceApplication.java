package lab.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * inventory-service — склад. Резервирует товар двумя путями:
 * синхронно — POST /api/reserve (его зовёт order-service по HTTP),
 * асинхронно — слушает order.created и отвечает событием inventory.reserved или inventory.rejected.
 * <pre>
 *  api/        HTTP API склада (/api/reserve, /api/release)
 *  domain/     резерв и его отмена — вся бизнес-логика склада
 *  events/     контракт: какие события сервис слушает и какие публикует
 *  messaging/  шаг саги склада ({@code InventorySaga}) и инфраструктура брокеров: rabbit/ и kafka/
 *  labtools/   служебное для панели стенда (/lab/**): состояние базы, сброс
 * </pre>
 */
@SpringBootApplication
public class InventoryServiceApplication {
    /** Запуск Spring Boot: HTTP API склада и слушатели RabbitMQ и Kafka. */
    public static void main(String[] args) {
        SpringApplication.run(InventoryServiceApplication.class, args);
    }
}
