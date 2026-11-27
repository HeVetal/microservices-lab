package lab.common;

import io.micrometer.observation.ObservationPredicate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.stereotype.Component;

@Configuration
@EnableScheduling
public class LabCommonConfig {

    /** Сообщения в брокере — JSON, их удобно читать в консоли RabbitMQ. */
    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    /**
     * Не засоряем Jaeger: опрос панели (/api/state, /chaos), actuator и тики планировщика
     * трассировать не нужно — иначе реальные бизнес-трассы утонут в шуме.
     */
    @Bean
    public ObservationPredicate skipNoise() {
        return (name, ctx) -> {
            if (name.startsWith("tasks.scheduled")) {
                return false;
            }
            if (ctx instanceof ServerRequestObservationContext server) {
                String uri = server.getCarrier().getRequestURI();
                return !(uri.startsWith("/api/state") || uri.startsWith("/api/reset")
                        || uri.startsWith("/chaos") || uri.startsWith("/actuator"));
            }
            return true;
        };
    }

    /**
     * Идемпотентный потребитель: запоминаем eventId в той же базе.
     * Если событие уже было — повторно не обрабатываем (брокер может доставить дубль).
     */
    @Component
    public static class Idempotency {
        private final JdbcTemplate jdbc;

        public Idempotency(JdbcTemplate jdbc) {
            this.jdbc = jdbc;
        }

        /** true — событие новое, его надо обработать; false — дубль. */
        public boolean firstTime(String eventId) {
            return jdbc.update("insert into processed_event(event_id) values (?) on conflict do nothing", eventId) == 1;
        }
    }
}
