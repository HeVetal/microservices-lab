package lab.order.messaging;

/** Через какой брокер идёт асинхронный заказ. */
public enum Transport {
    RABBIT, KAFKA;

    /** Транспорт из запроса панели ("KAFKA"/"RABBIT"). Всё, кроме KAFKA, считается RabbitMQ. */
    public static Transport parse(String value) {
        return "KAFKA".equalsIgnoreCase(value) ? KAFKA : RABBIT;
    }
}
