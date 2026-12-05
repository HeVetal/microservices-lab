package lab.platform.chaos;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.annotation.Order;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/** Хаос для бизнес-API (/api/**). Служебные /lab/** не трогаем — панель продолжает видеть базы. */
@Order(20)
public class ChaosHttpFilter extends OncePerRequestFilter {
    private final Chaos chaos;

    public ChaosHttpFilter(Chaos chaos) {
        this.chaos = chaos;
    }

    /** Хаос только для /api/**: служебные /lab/** и /actuator работают всегда. */
    @Override
    protected boolean shouldNotFilter(HttpServletRequest req) {
        return !req.getRequestURI().startsWith("/api/");
    }

    /** down → 503; иначе задержка и, возможно, случайный 500 из {@link Chaos#apply}; потом обычная обработка запроса. */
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

    /** Ответ об ошибке в том же формате, что у ApiErrors сервисов: {"error": "..."}. */
    private static void write(HttpServletResponse res, int status, String message) throws IOException {
        res.setStatus(status);
        res.setContentType("application/json;charset=UTF-8");
        res.getWriter().write("{\"error\":\"" + message.replace("\"", "'") + "\"}");
    }
}
