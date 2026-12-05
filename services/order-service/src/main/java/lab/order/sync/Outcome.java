package lab.order.sync;

import java.util.LinkedHashMap;
import java.util.Map;

/** Итог синхронного заказа: статус и пояснение для таблицы заказов. */
record Outcome(String status, String note) {

    /** Склад зарезервировал, оплата прошла. */
    static Outcome confirmed() {
        return new Outcome("CONFIRMED", null);
    }

    /** Бизнес-отказ склада (409): товара не хватает. */
    static Outcome rejected(String reason) {
        return new Outcome("REJECTED", reason);
    }

    /** Бизнес-отказ оплаты (402): денег не хватает. В note — причина и итог компенсации. */
    static Outcome paymentFailed(String note) {
        return new Outcome("PAYMENT_FAILED", note);
    }

    /** Технический сбой: сосед не ответил, ответил 5xx или предохранитель открыт. */
    static Outcome failed(String note) {
        return new Outcome("FAILED", note);
    }

    /** JSON-ответ {@code POST /api/orders/sync}: id, статус, пояснение, время и шаги. Эти поля читает панель. */
    Map<String, Object> toResponse(long id, long elapsedMs, Steps steps) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", id);
        result.put("status", status);
        result.put("note", note);
        result.put("elapsedMs", elapsedMs);
        result.put("steps", steps.list());
        return result;
    }
}
