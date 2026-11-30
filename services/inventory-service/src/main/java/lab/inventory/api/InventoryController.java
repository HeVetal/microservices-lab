package lab.inventory.api;

import lab.inventory.domain.InventoryService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;

/** Синхронный вход: его вызывает order-service по HTTP. */
@RestController
@RequestMapping("/api")
public class InventoryController {
    private final InventoryService inventory;

    public InventoryController(InventoryService inventory) {
        this.inventory = inventory;
    }

    public record ReserveRequest(long orderId, String item, int qty) {
    }

    public record ReleaseRequest(long orderId) {
    }

    /** 200 — зарезервировано, 409 — товара не хватает (бизнес-отказ, его не ретраят). */
    @PostMapping("/reserve")
    public Map<String, Object> reserve(@RequestBody ReserveRequest req) {
        String status = inventory.reserve(req.orderId(), req.item(), req.qty(), "HTTP");
        if (!status.equals(InventoryService.RESERVED)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Недостаточно товара '" + req.item() + "'");
        }
        return Map.of("status", status);
    }

    /** Компенсация синхронной саги. */
    @PostMapping("/release")
    public Map<String, Object> release(@RequestBody ReleaseRequest req) {
        return Map.of("released", inventory.release(req.orderId()));
    }
}
