package lab.common;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.annotation.Order;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;

/** Веб-обвязка, общая для всех сервисов. */
public final class LabWebSupport {
    private LabWebSupport() {
    }

    /** Отдаёт клиенту X-Trace-Id, чтобы панель могла найти трассу в Jaeger. */
    @Component
    @Order(10)
    public static class TraceIdFilter extends OncePerRequestFilter {
        private final Tracer tracer;

        public TraceIdFilter(Tracer tracer) {
            this.tracer = tracer;
        }

        @Override
        protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
                throws ServletException, IOException {
            Span span = tracer.currentSpan();
            if (span != null) {
                res.setHeader("X-Trace-Id", span.context().traceId());
            }
            chain.doFilter(req, res);
        }
    }

    /** Применяет хаос к бизнес-эндпоинтам /api/** (служебные /api/state и /api/reset не трогаем). */
    @Component
    @Order(20)
    public static class ChaosFilter extends OncePerRequestFilter {
        private final Chaos chaos;

        public ChaosFilter(Chaos chaos) {
            this.chaos = chaos;
        }

        @Override
        protected boolean shouldNotFilter(HttpServletRequest req) {
            String uri = req.getRequestURI();
            return !uri.startsWith("/api/") || uri.startsWith("/api/state") || uri.startsWith("/api/reset");
        }

        @Override
        protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
                throws ServletException, IOException {
            if (chaos.get().down()) {
                write(res, 503, "Сервис недоступен (хаос: down)");
                return;
            }
            try {
                chaos.apply("HTTP " + req.getRequestURI());
            } catch (Chaos.ChaosException e) {
                write(res, 500, e.getMessage());
                return;
            }
            chain.doFilter(req, res);
        }

        private static void write(HttpServletResponse res, int status, String message) throws IOException {
            res.setStatus(status);
            res.setContentType("application/json;charset=UTF-8");
            res.getWriter().write("{\"error\":\"" + message.replace("\"", "'") + "\"}");
        }
    }

    @RestController
    public static class ChaosController {
        private final Chaos chaos;

        public ChaosController(Chaos chaos) {
            this.chaos = chaos;
        }

        @GetMapping("/chaos")
        public Chaos.Settings get() {
            return chaos.get();
        }

        @PostMapping("/chaos")
        public Chaos.Settings set(@RequestBody Chaos.Settings settings) {
            return chaos.set(settings);
        }
    }

    @RestControllerAdvice
    public static class Errors {
        @ExceptionHandler(LabException.class)
        public ResponseEntity<Map<String, Object>> lab(LabException e) {
            return ResponseEntity.status(e.status).body(Map.of("error", e.getMessage()));
        }
    }

    /** Бизнес-ошибка с HTTP-статусом. */
    public static class LabException extends RuntimeException {
        final int status;

        public LabException(int status, String message) {
            super(message);
            this.status = status;
        }
    }
}
