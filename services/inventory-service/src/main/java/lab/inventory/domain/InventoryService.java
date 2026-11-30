package lab.inventory.domain;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

/** Склад: резерв товара под заказ и его отмена. Не знает, пришёл запрос по HTTP или из брокера. */
@Service
public class InventoryService {
    public static final String RESERVED = "RESERVED";

    private final JdbcTemplate jdbc;

    public InventoryService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Идемпотентно: повторный резерв того же заказа вернёт прежний результат.
     *
     * @param via каким путём пришёл запрос (HTTP, RABBIT, KAFKA) — только для наглядности в таблице
     * @return RESERVED или REJECTED
     */
    @Transactional
    public String reserve(long orderId, String item, int qty, String via) {
        List<String> existing = jdbc.queryForList(
                "select status from reservation where order_id = ?", String.class, orderId);
        if (!existing.isEmpty()) {
            return existing.get(0);
        }
        // select ... for update — блокируем строку, чтобы два параллельных заказа не «продали» один товар
        List<Integer> available = jdbc.queryForList(
                "select available from stock where item = ? for update", Integer.class, item);
        String status = !available.isEmpty() && available.get(0) >= qty ? RESERVED : "REJECTED";
        if (status.equals(RESERVED)) {
            jdbc.update("update stock set available = available - ?, reserved = reserved + ? where item = ?",
                    qty, qty, item);
        }
        jdbc.update("insert into reservation(order_id, item, qty, status, via) values (?, ?, ?, ?, ?)",
                orderId, item, qty, status, via);
        return status;
    }

    /** Компенсация: вернуть товар на склад, если заказ не оплатился. */
    @Transactional
    public boolean release(long orderId) {
        List<Map<String, Object>> rows = jdbc.queryForList(
                "select item, qty from reservation where order_id = ? and status = 'RESERVED' for update", orderId);
        if (rows.isEmpty()) {
            return false;
        }
        Map<String, Object> r = rows.get(0);
        jdbc.update("update stock set available = available + ?, reserved = reserved - ? where item = ?",
                r.get("qty"), r.get("qty"), r.get("item"));
        jdbc.update("update reservation set status = 'RELEASED', updated_at = now() where order_id = ?", orderId);
        return true;
    }
}
