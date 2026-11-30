package lab.order.events;

/**
 * Типы событий, с которыми работает order-service. Тип = routing key в RabbitMQ и имя топика в Kafka.
 * <ul>
 *   <li>публикует: order.created;</li>
 *   <li>слушает: inventory.rejected, payment.completed, payment.failed.</li>
 * </ul>
 * Общей библиотеки с событиями нет: каждый сервис описывает контракт сам и читает только нужные поля.
 * Связь между сервисами — только имена событий и JSON.
 */
public final class EventTypes {
    public static final String ORDER_CREATED = "order.created";
    public static final String INVENTORY_REJECTED = "inventory.rejected";
    public static final String PAYMENT_COMPLETED = "payment.completed";
    public static final String PAYMENT_FAILED = "payment.failed";

    private EventTypes() {
    }
}
