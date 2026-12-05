package lab.platform.tracing;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.annotation.Order;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/** Отдаёт клиенту X-Trace-Id, чтобы панель могла найти трассу в Jaeger. */
@Order(10)
public class TraceIdHeaderFilter extends OncePerRequestFilter {
    private final Tracer tracer;

    public TraceIdHeaderFilter(Tracer tracer) {
        this.tracer = tracer;
    }

    /** Кладёт traceId текущего span'а в заголовок ответа X-Trace-Id. Панель по нему открывает трассу в Jaeger. */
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
