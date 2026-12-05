package lab.order.sync;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.function.Supplier;

/**
 * Техника синхронного вызова одного соседа: HTTP-клиенты, таймауты, Retry и Circuit Breaker.
 * Бизнес-смысла здесь нет: его добавляют {@link InventoryClient} и {@link BillingClient}.
 * <ul>
 *   <li><b>naive</b> — таймаут 30 с, без ретраев и предохранителя. Медленный сосед = медленный ты.</li>
 *   <li><b>resilient</b> — таймаут 1 с, 3 попытки с паузой (Retry) и Circuit Breaker:
 *       если сосед стабильно падает, предохранитель «размыкается» и следующие запросы
 *       мгновенно отбиваются, не нагружая больного и не держа потоки (fail fast).</li>
 * </ul>
 */
class NeighbourHttp {
    private static final CircuitBreakerConfig BREAKER = CircuitBreakerConfig.custom()
            .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
            .slidingWindowSize(6)                       // смотрим на последние 6 вызовов
            .minimumNumberOfCalls(4)                    // решаем не раньше 4-х
            .failureRateThreshold(50)                   // >=50% ошибок -> OPEN
            .waitDurationInOpenState(Duration.ofSeconds(10)) // 10 с не беспокоим соседа
            .permittedNumberOfCallsInHalfOpenState(2)   // потом 2 пробных вызова (HALF_OPEN)
            .automaticTransitionFromOpenToHalfOpenEnabled(true)
            .recordExceptions(ResourceAccessException.class, HttpServerErrorException.class)
            .build();

    private static final RetryConfig RETRY = RetryConfig.custom()
            .maxAttempts(3)
            .waitDuration(Duration.ofMillis(200))
            .retryExceptions(ResourceAccessException.class, HttpServerErrorException.class)
            .ignoreExceptions(CallNotPermittedException.class) // предохранитель открыт — ретраить бессмысленно
            .build();

    private final String name;
    private final String baseUrl;
    private final RestClient naive;
    private final RestClient fast;
    private final CircuitBreaker breaker;
    private final Retry retry;

    NeighbourHttp(String name, String baseUrl, RestClient.Builder builder) {
        this.name = name;
        this.baseUrl = baseUrl;
        // builder от Spring Boot уже инструментирован: traceparent уходит в заголовках, вызов виден в трассе
        this.naive = builder.clone().requestFactory(factory(Duration.ofSeconds(30))).build();
        this.fast = builder.clone().requestFactory(factory(Duration.ofSeconds(1))).build();
        this.breaker = CircuitBreaker.of(name, BREAKER);
        this.retry = Retry.of(name, RETRY);
    }

    /** JDK HttpClient с таймаутом соединения 500 мс и заданным таймаутом ответа. */
    private static JdkClientHttpRequestFactory factory(Duration readTimeout) {
        HttpClient http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(500))
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(http);
        factory.setReadTimeout(readTimeout);
        return factory;
    }

    /** Ответ соседа: статус + тело. 5xx и сетевые ошибки — исключения (их ретраим), 4xx — бизнес-ответ. */
    record Reply(int status, Map<?, ?> body) {
        /** Текст отказа из тела ответа соседа ({"error": "..."}). */
        String error() {
            return body == null ? "" : String.valueOf(body.get("error"));
        }
    }

    /** Предохранитель этого соседа. */
    CircuitBreaker breaker() {
        return breaker;
    }

    /** Вызов в выбранном режиме. Каждая попытка записывается в шаги. */
    Reply call(String path, Object body, boolean resilient, Steps steps) {
        RestClient client = resilient ? fast : naive;
        Supplier<Reply> attempt = () -> {
            long t = System.nanoTime();
            try {
                Reply r = post(client, baseUrl + path, body);
                steps.add(name + " → HTTP " + r.status() + " за " + Steps.ms(t) + " мс");
                return r;
            } catch (RuntimeException e) {
                steps.add(name + " ✗ " + Steps.describe(e) + " за " + Steps.ms(t) + " мс");
                throw e;
            }
        };
        if (!resilient) {
            return attempt.get();
        }
        // Retry снаружи, Circuit Breaker внутри: каждая попытка учитывается предохранителем
        return Retry.decorateSupplier(retry, CircuitBreaker.decorateSupplier(breaker, attempt)).get();
    }

    /** Один вызов с коротким таймаутом, без Retry и предохранителя. */
    Reply callOnce(String path, Object body) {
        return post(fast, baseUrl + path, body);
    }

    /** Один HTTP POST с JSON. 5xx превращается в HttpServerErrorException, 2xx и 4xx возвращаются как {@link Reply}. */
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
}
