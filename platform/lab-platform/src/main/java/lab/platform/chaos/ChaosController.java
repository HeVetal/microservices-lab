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

    /** GET /lab/chaos: текущие настройки хаоса. Панель опрашивает раз в 1.5 с, по ответу рисует online/offline. */
    @GetMapping
    public Chaos.Settings get() {
        return chaos.get();
    }

    /** POST /lab/chaos: применить настройки из панели (задержка, доля сбоев, down). */
    @PostMapping
    public Chaos.Settings set(@RequestBody Chaos.Settings settings) {
        return chaos.set(settings);
    }
}
