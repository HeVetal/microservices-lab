package lab.inventory.events;

/**
 * Типы событий, с которыми работает inventory-service. Тип = routing key в RabbitMQ и имя топика в Kafka.
 * <ul>
 *   <li>слушает: order.created (зарезервировать), payment.failed (снять резерв — компенсация);</li>
 *   <li>публикует: inventory.reserved, inventory.rejected.</li>
 * </ul>
 */
public final class EventTypes {
    public static final String ORDER_CREATED = "order.created";
    public static final String PAYMENT_FAILED = "payment.failed";
    public static final String INVENTORY_RESERVED = "inventory.reserved";
    public static final String INVENTORY_REJECTED = "inventory.rejected";

    private EventTypes() {
    }
}
