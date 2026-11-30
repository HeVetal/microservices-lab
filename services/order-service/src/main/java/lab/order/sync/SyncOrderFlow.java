package lab.order.sync;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import lab.order.domain.Catalog;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.function.Supplier;

/**
 * Синхронная цепочка: order → inventory → billing по HTTP.
 * <p>
 * Два режима клиента, чтобы увидеть разницу на практике:
 * <ul>
 *   <li><b>naive</b> — таймаут 30 с, без ретраев и предохранителя. Медленный сосед = медленный ты.</li>
 *   <li><b>resilient</b> — таймаут 1 с, 3 попытки с паузой (Retry) и Circuit Breaker:
 *       если сосед стабильно падает, предохранитель «размыкается» и следующие запросы
 *       мгновенно отбиваются, не нагружая больного и не держа потоки (fail fast).</li>
 * </ul>
 * Транзакции между сервисами нет: если склад зарезервировал, а оплата не прошла — делаем
 * компенсацию (отмену резерва) отдельным вызовом. И она тоже может не пройти.
 */
@Service
public class SyncOrderFlow {
    private final String inventoryUrl;
    private final String billingUrl;
    private final RestClient naive;
    private final RestClient fast;
    private final CircuitBreaker inventoryBreaker;
    private final CircuitBreaker billingBreaker;
    private final Retry inventoryRetry;
    private final Retry billingRetry;
    private final JdbcTemplate jdbc;
    private final Tracer tracer;

    public SyncOrderFlow(RestClient.Builder builder, JdbcTemplate jdbc, Tracer tracer,
                         @Value("${clients.inventory-url}") String inventoryUrl,
                         @Value("${clients.billing-url}") String billingUrl) {
        // builder от Spring Boot уже инструментирован: traceparent уходит в заголовках, вызов виден в трассе
        this.naive = builder.clone().requestFactory(factory(Duration.ofSeconds(30))).build();
        this.fast = builder.clone().requestFactory(factory(Duration.ofSeconds(1))).build();
        this.jdbc = jdbc;
        this.tracer = tracer;
        this.inventoryUrl = inventoryUrl;
        this.billingUrl = billingUrl;

        CircuitBreakerConfig cbConfig = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(6)                       // смотрим на последние 6 вызовов
                .minimumNumberOfCalls(4)                    // решаем не раньше 4-х
                .failureRateThreshold(50)                   // >=50% ошибок -> OPEN
                .waitDurationInOpenState(Duration.ofSeconds(10)) // 10 с не беспокоим соседа
                .permittedNumberOfCallsInHalfOpenState(2)   // потом 2 пробных вызова (HALF_OPEN)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordExceptions(ResourceAccessException.class, HttpServerErrorException.class)
                .build();
        this.inventoryBreaker = CircuitBreaker.of("inventory", cbConfig);
        this.billingBreaker = CircuitBreaker.of("billing", cbConfig);

        RetryConfig retryConfig = RetryConfig.custom()
                .maxAttempts(3)
                .waitDuration(Duration.ofMillis(200))
                .retryExceptions(ResourceAccessException.class, HttpServerErrorException.class)
                .ignoreExceptions(CallNotPermittedException.class) // предохранитель открыт — ретраить бессмысленно
                .build();
        this.inventoryRetry = Retry.of("inventory", retryConfig);
        this.billingRetry = Retry.of("billing", retryConfig);
    }

    private static JdkClientHttpRequestFactory factory(Duration readTimeout) {
        HttpClient http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(500))
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(http);
        factory.setReadTimeout(readTimeout);
        return factory;
    }

    /** Предохранители — чтобы панель показала их состояние. */
    public List<CircuitBreaker> breakers() {
        return List.of(inventoryBreaker, billingBreaker);
    }

    /** Ответ соседа: статус + тело. 5xx и сетевые ошибки — исключения (их ретраим), 4xx — бизнес-ответ. */
    record Reply(int status, Map<?, ?> body) {
        String error() {
            return body == null ? "" : String.valueOf(body.get("error"));
        }
    }

    public Map<String, Object> placeOrder(String item, int qty, boolean resilient) {
        long started = System.nanoTime();
        int amount = Catalog.amount(item, qty);
        Span span = tracer.currentSpan();
        String traceId = span == null ? null : span.context().traceId();
        Long id = jdbc.queryForObject("insert into orders(item, qty, amount, mode, status, trace_id) "
                + "values (?, ?, ?, 'SYNC', 'NEW', ?) returning id", Long.class, item, qty, amount, traceId);

        List<String> steps = new ArrayList<>();
        String status;
        String note = null;
        boolean reserved = false;
        try {
            Reply inv = call("inventory", resilient, inventoryUrl + "/api/reserve",
                    Map.of("orderId", id, "item", item, "qty", qty), steps);
            if (inv.status() == 409) {
                status = "REJECTED";
                note = inv.error();
            } else {
                reserved = true;
                Reply bill = call("billing", resilient, billingUrl + "/api/charge",
                        Map.of("orderId", id, "amount", amount), steps);
                if (bill.status() == 402) {
                    status = "PAYMENT_FAILED";
                    note = bill.error() + compensate(id, steps);
                } else {
                    status = "CONFIRMED";
                }
            }
        } catch (CallNotPermittedException e) {
            steps.add(e.getCausingCircuitBreakerName() + " ⛔ Circuit breaker OPEN — запрос даже не отправлен");
            status = "FAILED";
            note = "Fail fast: предохранитель " + e.getCausingCircuitBreakerName() + " открыт"
                    + (reserved ? compensate(id, steps) : "");
        } catch (RuntimeException e) {
            status = "FAILED";
            note = describe(e) + (reserved ? compensate(id, steps) : "");
            if (!reserved && e instanceof ResourceAccessException) {
                note += " ⚠ Таймаут ≠ отказ: склад мог всё-таки дообработать запрос и зарезервировать товар"
                        + " («призрачный резерв» — сравните с таблицей склада)";
            }
        }

        long elapsed = (System.nanoTime() - started) / 1_000_000;
        jdbc.update("update orders set status = ?, note = ?, elapsed_ms = ?, updated_at = now() where id = ?",
                status, note, elapsed, id);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", id);
        result.put("status", status);
        result.put("note", note);
        result.put("elapsedMs", elapsed);
        result.put("steps", steps);
        return result;
    }

    private Reply call(String name, boolean resilient, String url, Object body, List<String> steps) {
        RestClient client = resilient ? fast : naive;
        Supplier<Reply> attempt = () -> {
            long t = System.nanoTime();
            try {
                Reply r = post(client, url, body);
                steps.add(name + " → HTTP " + r.status() + " за " + ms(t) + " мс");
                return r;
            } catch (RuntimeException e) {
                steps.add(name + " ✗ " + describe(e) + " за " + ms(t) + " мс");
                throw e;
            }
        };
        if (!resilient) {
            return attempt.get();
        }
        CircuitBreaker cb = name.equals("inventory") ? inventoryBreaker : billingBreaker;
        Retry retry = name.equals("inventory") ? inventoryRetry : billingRetry;
        // Retry снаружи, Circuit Breaker внутри: каждая попытка учитывается предохранителем
        return Retry.decorateSupplier(retry, CircuitBreaker.decorateSupplier(cb, attempt)).get();
    }

    private static Reply post(RestClient client, String url, Object body) {
        try {
            return client.post().uri(url).body(body).exchange((request, response) -> {
                int code = response.getStatusCode().value();
                if (code >= 500) {
                    throw new HttpServerErrorException(response.getStatusCode(), "HTTP " + code);
                }
                return new Reply(code, response.bodyTo(Map.class));
            });
        } catch (CancellationException e) {
            // JDK HttpClient иногда сообщает о read-timeout отменой запроса — приводим к единому виду,
            // иначе Retry его не повторит, а Circuit Breaker не посчитает
            throw new ResourceAccessException("timeout", new HttpTimeoutException("read timeout"));
        }
    }

    /** Компенсирующее действие саги: отменить резерв на складе. */
    private String compensate(long orderId, List<String> steps) {
        long t = System.nanoTime();
        try {
            post(fast, inventoryUrl + "/api/release", Map.of("orderId", orderId));
            steps.add("inventory ↩ компенсация: резерв снят за " + ms(t) + " мс");
            return " (резерв снят)";
        } catch (RuntimeException e) {
            steps.add("inventory ✗ компенсация не удалась: " + describe(e));
            return " ⚠ компенсация не удалась — товар завис в резерве!";
        }
    }

    private static String describe(Throwable e) {
        if (e instanceof ResourceAccessException) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            return "нет ответа (" + root.getClass().getSimpleName() + ")";
        }
        if (e instanceof HttpServerErrorException http) {
            return "ошибка сервера " + http.getStatusCode().value();
        }
        return e.getClass().getSimpleName() + ": " + e.getMessage();
    }

    private static long ms(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}
