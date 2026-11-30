package lab.platform.chaos;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Пульт хаоса для панели. */
@RestController
@RequestMapping("/lab/chaos")
public class ChaosController {
    private final Chaos chaos;

    public ChaosController(Chaos chaos) {
        this.chaos = chaos;
    }

    @GetMapping
    public Chaos.Settings get() {
        return chaos.get();
    }

    @PostMapping
    public Chaos.Settings set(@RequestBody Chaos.Settings settings) {
        return chaos.set(settings);
    }
}
