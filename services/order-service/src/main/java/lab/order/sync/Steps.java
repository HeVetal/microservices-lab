package lab.order.sync;

import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

import java.util.ArrayList;
import java.util.List;

/** Журнал одного синхронного заказа: что и за сколько произошло. Панель показывает его под заказом. */
class Steps {
    private final long started = System.nanoTime();
    private final List<String> list = new ArrayList<>();

    /** Записать шаг: попытку вызова, отказ предохранителя или компенсацию. */
    void add(String step) {
        list.add(step);
    }

    /** Все шаги по порядку — уходят в ответ клиенту. */
    List<String> list() {
        return list;
    }

    /** Сколько миллисекунд прошло с начала заказа. */
    long elapsedMs() {
        return ms(started);
    }

    /** Миллисекунды от момента {@code startNanos} (из System.nanoTime) до сейчас. */
    static long ms(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    /** Ошибка вызова по-человечески: «нет ответа (HttpTimeoutException)», «ошибка сервера 503». */
    static String describe(Throwable e) {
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
}
