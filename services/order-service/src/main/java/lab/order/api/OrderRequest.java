package lab.order.api;

/**
 * Запрос на заказ из панели.
 *
 * @param resilient только для синхронного режима: клиент с таймаутом, Retry и Circuit Breaker
 * @param transport только для асинхронного режима: RABBIT или KAFKA
 */
public record OrderRequest(String item, int qty, boolean resilient, String transport) {
}
