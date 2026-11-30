package lab.platform;

import io.micrometer.observation.ObservationPredicate;
import lab.platform.chaos.Chaos;
import lab.platform.chaos.ChaosController;
import lab.platform.chaos.ChaosHttpFilter;
import lab.platform.chaos.ChaosListenerAspect;
import lab.platform.tracing.TraceIdHeaderFilter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.server.observation.ServerRequestObservationContext;

/**
 * Всё служебное, что стенд добавляет в каждый сервис. Подключается автоматически,
 * когда lab-platform лежит в classpath (см. META-INF/spring/...AutoConfiguration.imports).
 * <ul>
 *   <li>хаос: задержки, сбои и «падение» для HTTP ({@link ChaosHttpFilter}) и слушателей брокеров ({@link ChaosListenerAspect});</li>
 *   <li>пульт хаоса: GET/POST /lab/chaos;</li>
 *   <li>заголовок X-Trace-Id, по которому панель находит трассу в Jaeger.</li>
 * </ul>
 * Служебные эндпоинты сервисов живут под /lab/**, бизнес-API — под /api/**.
 */
@AutoConfiguration
@Import({Chaos.class, ChaosHttpFilter.class, ChaosListenerAspect.class, ChaosController.class,
        TraceIdHeaderFilter.class})
public class LabPlatformAutoConfiguration {

    /** Опрос панели (/lab/**) и actuator не трассируем — иначе бизнес-трассы утонут в шуме. */
    @Bean
    public ObservationPredicate labSkipServiceEndpoints() {
        return (name, ctx) -> !(ctx instanceof ServerRequestObservationContext server
                && (server.getCarrier().getRequestURI().startsWith("/lab/")
                || server.getCarrier().getRequestURI().startsWith("/actuator")));
    }
}
