package lab.platform.chaos;

import org.aspectj.lang.JoinPoint;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Before;

/**
 * Хаос для слушателей брокеров: срабатывает перед каждым методом с @RabbitListener или @KafkaListener.
 * Бизнес-код про хаос ничего не знает. Для брокера исключение выглядит как обычный сбой обработки,
 * поэтому работают настоящие механизмы: повторы, DLQ в RabbitMQ, DLT в Kafka.
 */
@Aspect
public class ChaosListenerAspect {
    private final Chaos chaos;

    public ChaosListenerAspect(Chaos chaos) {
        this.chaos = chaos;
    }

    /**
     * Перед каждым слушателем: задержка и, возможно, исключение из {@link Chaos#apply}.
     * Исключение уходит в контейнер слушателя, и срабатывают его повторы и DLQ/DLT.
     */
    @Before("@annotation(org.springframework.amqp.rabbit.annotation.RabbitListener)"
            + " || @annotation(org.springframework.kafka.annotation.KafkaListener)")
    public void beforeListener(JoinPoint jp) {
        chaos.apply("слушатель " + jp.getSignature().getDeclaringType().getSimpleName()
                + "." + jp.getSignature().getName());
    }
}
