package lab.billing.messaging;

/** Через какой брокер пришло событие (и через какой уйдёт ответ). */
public enum Transport {
    RABBIT, KAFKA
}
