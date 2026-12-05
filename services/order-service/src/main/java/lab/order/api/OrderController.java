package lab.order.api;

import lab.order.async.AsyncOrderFlow;
import lab.order.messaging.Transport;
import lab.order.sync.SyncOrderFlow;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/orders")
public class OrderController {
    private final SyncOrderFlow sync;
    private final AsyncOrderFlow async;

    public OrderController(SyncOrderFlow sync, AsyncOrderFlow async) {
        this.sync = sync;
        this.async = async;
    }

    /** Синхронно через {@link SyncOrderFlow}: order сам вызывает склад и оплату, ответ — итоговый статус заказа. */
    @PostMapping("/sync")
    public Map<String, Object> createSync(@RequestBody OrderRequest req) {
        return sync.placeOrder(req.item(), req.qty(), req.resilient());
    }

    /** Асинхронно через {@link AsyncOrderFlow}: заказ и событие в outbox, 202 Accepted сразу, итог придёт событием. */
    @PostMapping("/async")
    public ResponseEntity<Map<String, Object>> createAsync(@RequestBody OrderRequest req) {
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(async.placeOrder(req.item(), req.qty(), Transport.parse(req.transport())));
    }
}
