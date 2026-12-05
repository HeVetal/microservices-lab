package lab.billing.domain;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

/** Списание со счёта клиента. Не знает, пришёл запрос по HTTP или из брокера. */
@Service
public class BillingService {

    /** Результат оплаты: COMPLETED или FAILED с причиной. */
    public record Payment(String status, String reason) {
        /** Деньги списаны. */
        public boolean completed() {
            return "COMPLETED".equals(status);
        }
    }

    private final JdbcTemplate jdbc;

    public BillingService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Идемпотентно по orderId: повторная оплата того же заказа деньги второй раз не спишет.
     *
     * @param via каким путём пришёл запрос (HTTP, RABBIT, KAFKA) — только для наглядности в таблице
     */
    @Transactional
    public Payment charge(long orderId, int amount, String via) {
        List<Map<String, Object>> existing = jdbc.queryForList(
                "select status, reason from payment where order_id = ?", orderId);
        if (!existing.isEmpty()) {
            return new Payment((String) existing.get(0).get("status"), (String) existing.get(0).get("reason"));
        }
        int balance = jdbc.queryForObject(
                "select balance from account where id = 'customer' for update", Integer.class);
        boolean ok = balance >= amount;
        String reason = ok ? null : "Недостаточно средств: баланс " + balance + ", нужно " + amount;
        if (ok) {
            jdbc.update("update account set balance = balance - ? where id = 'customer'", amount);
        }
        Payment payment = new Payment(ok ? "COMPLETED" : "FAILED", reason);
        jdbc.update("insert into payment(order_id, amount, status, via, reason) values (?, ?, ?, ?, ?)",
                orderId, amount, payment.status(), via, reason);
        return payment;
    }
}
