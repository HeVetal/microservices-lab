package lab.order.domain;

import java.util.Map;

/** Цены товаров и расчёт суммы заказа. */
public final class Catalog {
    private static final Map<String, Integer> PRICES = Map.of("racket", 120, "balls", 5, "shoes", 80);

    private Catalog() {
    }

    /** Сумма заказа по прайсу. Неизвестный товар или qty ≤ 0 → IllegalArgumentException, API ответит 400. */
    public static int amount(String item, int qty) {
        Integer price = PRICES.get(item);
        if (price == null || qty <= 0) {
            throw new IllegalArgumentException("Неизвестный товар или количество");
        }
        return price * qty;
    }
}
