package lab.console;

import lab.console.kafka.KafkaInspector;
import lab.console.rabbit.RabbitTools;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class ConsoleController {
    private final KafkaInspector kafka;
    private final RabbitTools rabbit;

    public ConsoleController(KafkaInspector kafka, RabbitTools rabbit) {
        this.kafka = kafka;
        this.rabbit = rabbit;
    }

    @GetMapping("/kafka")
    public Map<String, Object> kafka() {
        try {
            return Map.of("topics", kafka.topics());
        } catch (Exception e) {
            return Map.of("error", "Kafka недоступна: " + e.getClass().getSimpleName());
        }
    }

    @GetMapping("/kafka/history")
    public Map<String, Object> history() {
        return Map.of("events", kafka.history());
    }

    @PostMapping("/kafka/replay")
    public Map<String, Object> replayDlt(@RequestParam String topic) {
        return Map.of("replayed", kafka.replayDlt(topic));
    }

    @PostMapping("/rabbit/replay")
    public Map<String, Object> replayDlq(@RequestParam String queue) {
        return Map.of("replayed", rabbit.replayDlq(queue));
    }

    /** Очистить брокеры: все очереди RabbitMQ и все записи Kafka. Базы сервисов чистят сами сервисы (/lab/reset). */
    @PostMapping("/reset")
    public Map<String, Object> reset() {
        Map<String, Object> result = new LinkedHashMap<>();
        try {
            result.put("rabbitQueuesPurged", rabbit.purgeAll());
        } catch (Exception e) {
            result.put("rabbit", "не очищен: " + e.getMessage());
        }
        try {
            kafka.purge();
            result.put("kafka", "очищена");
        } catch (Exception e) {
            result.put("kafka", "не очищена: " + e.getMessage());
        }
        return result;
    }
}
