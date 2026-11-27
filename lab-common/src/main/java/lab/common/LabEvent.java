package lab.common;

import java.time.Instant;
import java.util.UUID;

/**
 * Единый «конверт» события, которое летает через RabbitMQ.
 * eventId нужен потребителям для идемпотентности: брокер гарантирует at-least-once,
 * то есть одно и то же сообщение может прийти дважды.
 */
public record LabEvent(
        String eventId,
        String type,
        long orderId,
        String item,
        int qty,
        int amount,
        String reason,
        Instant occurredAt
) {
    public static LabEvent of(String type, long orderId, String item, int qty, int amount, String reason) {
        return new LabEvent(UUID.randomUUID().toString(), type, orderId, item, qty, amount, reason, Instant.now());
    }
}
