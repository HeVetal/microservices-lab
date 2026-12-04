package lab.order.sync;

import java.util.LinkedHashMap;
import java.util.Map;

/** Итог синхронного заказа: статус и пояснение для таблицы заказов. */
record Outcome(String status, String note) {

    static Outcome confirmed() {
        return new Outcome("CONFIRMED", null);
    }

    static Outcome rejected(String reason) {
        return new Outcome("REJECTED", reason);
    }

    static Outcome paymentFailed(String note) {
        return new Outcome("PAYMENT_FAILED", note);
    }

    static Outcome failed(String note) {
        return new Outcome("FAILED", note);
    }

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
