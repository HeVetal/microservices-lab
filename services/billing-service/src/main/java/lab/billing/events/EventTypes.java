package lab.billing.events;

/**
 * Типы событий, с которыми работает billing-service. Тип = routing key в RabbitMQ и имя топика в Kafka.
 * <ul>
 *   <li>слушает: inventory.reserved;</li>
 *   <li>публикует: payment.completed, payment.failed.</li>
 * </ul>
 */
public final class EventTypes {
    public static final String INVENTORY_RESERVED = "inventory.reserved";
    public static final String PAYMENT_COMPLETED = "payment.completed";
    public static final String PAYMENT_FAILED = "payment.failed";

    private EventTypes() {
    }
}
