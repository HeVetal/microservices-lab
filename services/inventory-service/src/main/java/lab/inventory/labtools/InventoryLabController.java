package lab.inventory.labtools;

import lab.inventory.messaging.ProcessedEvents;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** Служебное для панели стенда: состояние базы склада и сброс. В настоящем сервисе этого нет. */
@RestController
@RequestMapping("/lab")
public class InventoryLabController {
    private final JdbcTemplate jdbc;
    private final ProcessedEvents processed;

    public InventoryLabController(JdbcTemplate jdbc, ProcessedEvents processed) {
        this.jdbc = jdbc;
        this.processed = processed;
    }

    /** Остатки, последние резервы и счётчик дублей для панели. Панель опрашивает раз в 1.5 с. */
    @GetMapping("/state")
    public Map<String, Object> state() {
        return Map.of(
                "stock", jdbc.queryForList("select * from stock order by item"),
                "reservations", jdbc.queryForList(
                        "select order_id, item, qty, status, via, to_char(updated_at, 'HH24:MI:SS') as at "
                                + "from reservation order by updated_at desc limit 15"),
                "duplicatesSkipped", processed.duplicatesSkipped().get());
    }

    /** Очистить базу и вернуть остатки. Брокеры чистит lab-console. */
    @PostMapping("/reset")
    public Map<String, Object> reset() {
        jdbc.update("truncate reservation, processed_event");
        jdbc.update("update stock set reserved = 0, available = case item "
                + "when 'racket' then 10 when 'balls' then 50 when 'shoes' then 5 else available end");
        processed.duplicatesSkipped().set(0);
        return Map.of("ok", true);
    }
}
