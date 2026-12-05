package lab.order.sync;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import lab.order.domain.Catalog;
import lab.order.domain.Orders;
import lab.order.sync.BillingClient.Payment;
import lab.order.sync.InventoryClient.Reservation;
import org.springframework.stereotype.Service;
import org.springframework.web.client.ResourceAccessException;

import java.util.List;
import java.util.Map;

/**
 * Синхронная сага: order → inventory → billing по HTTP, клиент ждёт итог.
 * <p>
 * Два режима клиента (naive и resilient) — см. {@link NeighbourHttp}. Здесь только сценарий.
 * Транзакции между сервисами нет: если склад зарезервировал, а оплата не прошла — делаем
 * компенсацию (отмену резерва) отдельным вызовом. И она тоже может не пройти.
 */
@Service
public class SyncOrderFlow {
    private final Orders orders;
    private final InventoryClient inventory;
    private final BillingClient billing;

    public SyncOrderFlow(Orders orders, InventoryClient inventory, BillingClient billing) {
        this.orders = orders;
        this.inventory = inventory;
        this.billing = billing;
    }

    /** Предохранители клиентов склада и оплаты. Их показывает и сбрасывает OrderLabController. */
    public List<CircuitBreaker> breakers() {
        return List.of(inventory.breaker(), billing.breaker());
    }

    /**
     * Синхронный заказ целиком: создать заказ в {@link Orders}, провести сагу по HTTP, записать итог.
     * Вызывает {@code POST /api/orders/sync}. Ответ — итог, время и журнал шагов для панели.
     */
    public Map<String, Object> placeOrder(String item, int qty, boolean resilient) {
        Steps steps = new Steps();
        int amount = Catalog.amount(item, qty);
        long id = orders.create(item, qty, amount, "SYNC", "NEW");

        Outcome outcome = reserveAndPay(id, item, qty, amount, resilient, steps);

        long elapsed = steps.elapsedMs();
        orders.finish(id, outcome.status(), outcome.note(), elapsed);
        return outcome.toResponse(id, elapsed, steps);
    }

    /**
     * Склад ({@link InventoryClient}) → оплата ({@link BillingClient}). Если после резерва что-то пошло не так —
     * снять резерв. Бизнес-отказы приходят результатом, сбои соседей — исключениями.
     */
    private Outcome reserveAndPay(long id, String item, int qty, int amount, boolean resilient, Steps steps) {
        boolean reserved = false;
        try {
            Reservation reservation = inventory.reserve(id, item, qty, resilient, steps);
            if (!reservation.ok()) {
                return Outcome.rejected(reservation.reason());
            }
            reserved = true;

            Payment payment = billing.charge(id, amount, resilient, steps);
            if (!payment.ok()) {
                return Outcome.paymentFailed(payment.reason() + compensate(id, steps));
            }
            return Outcome.confirmed();

        } catch (CallNotPermittedException e) {
            // Предохранитель открыт: запрос даже не ушёл
            String breaker = e.getCausingCircuitBreakerName();
            steps.add(breaker + " ⛔ Circuit breaker OPEN — запрос даже не отправлен");
            return Outcome.failed("Fail fast: предохранитель " + breaker + " открыт"
                    + (reserved ? compensate(id, steps) : ""));

        } catch (RuntimeException e) {
            // Сосед не ответил или ответил 5xx — в resilient-режиме уже после всех попыток
            String note = Steps.describe(e) + (reserved ? compensate(id, steps) : "");
            if (!reserved && e instanceof ResourceAccessException) {
                note += " ⚠ Таймаут ≠ отказ: склад мог всё-таки дообработать запрос и зарезервировать товар"
                        + " («призрачный резерв» — сравните с таблицей склада)";
            }
            return Outcome.failed(note);
        }
    }

    /**
     * Компенсирующее действие саги: отменить резерв через {@link InventoryClient#release}. Не повторяется:
     * не прошла — резерв завис. Возвращает хвост для примечания заказа.
     */
    private String compensate(long orderId, Steps steps) {
        long t = System.nanoTime();
        try {
            inventory.release(orderId);
            steps.add("inventory ↩ компенсация: резерв снят за " + Steps.ms(t) + " мс");
            return " (резерв снят)";
        } catch (RuntimeException e) {
            steps.add("inventory ✗ компенсация не удалась: " + Steps.describe(e));
            return " ⚠ компенсация не удалась — товар завис в резерве!";
        }
    }
}
