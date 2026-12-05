package lab.inventory.api;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;

/** Ошибки API в виде {"error": "..."}. */
@RestControllerAdvice
public class ApiErrors {

    /** Отказ из контроллера (409 «Недостаточно товара») → тот же статус и {"error": причина}. Это тело читает order-service. */
    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<Map<String, Object>> status(ResponseStatusException e) {
        return ResponseEntity.status(e.getStatusCode()).body(Map.of("error", String.valueOf(e.getReason())));
    }
}
