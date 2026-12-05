package lab.billing.labtools;

import lab.billing.messaging.ProcessedEvents;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** Служебное для панели стенда: состояние базы биллинга и сброс. В настоящем сервисе этого нет. */
@RestController
@RequestMapping("/lab")
public class BillingLabController {
    private final JdbcTemplate jdbc;
    private final ProcessedEvents processed;

    public BillingLabController(JdbcTemplate jdbc, ProcessedEvents processed) {
        this.jdbc = jdbc;
        this.processed = processed;
    }

    /** Баланс, последние платежи и счётчик дублей для панели. Панель опрашивает раз в 1.5 с. */
    @GetMapping("/state")
    public Map<String, Object> state() {
        return Map.of(
                "balance", jdbc.queryForObject("select balance from account where id = 'customer'", Integer.class),
                "payments", jdbc.queryForList(
                        "select order_id, amount, status, via, reason, to_char(created_at, 'HH24:MI:SS') as at "
                                + "from payment order by created_at desc limit 15"),
                "duplicatesSkipped", processed.duplicatesSkipped().get());
    }

    /** Очистить базу и вернуть баланс. Брокеры чистит lab-console. */
    @PostMapping("/reset")
    public Map<String, Object> reset() {
        jdbc.update("truncate payment, processed_event");
        jdbc.update("update account set balance = 1000 where id = 'customer'");
        processed.duplicatesSkipped().set(0);
        return Map.of("ok", true);
    }
}
