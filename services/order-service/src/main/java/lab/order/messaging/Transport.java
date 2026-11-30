package lab.order.messaging;

/** Через какой брокер идёт асинхронный заказ. */
public enum Transport {
    RABBIT, KAFKA;

    public static Transport parse(String value) {
        return "KAFKA".equalsIgnoreCase(value) ? KAFKA : RABBIT;
    }
}
