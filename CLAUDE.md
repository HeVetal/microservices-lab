# microservices-lab — контекст для Claude

Учебный стенд: три Spring Boot сервиса (order, inventory, billing), у каждого своя база. Они общаются тремя способами:
HTTP, RabbitMQ и Kafka. Цель — наглядно показать разницу между sync и async, отказоустойчивость и трассировку.
Главное — чтобы работало и было наглядно; production-качество не нужно.

Общение — на русском. Описание для людей — в [README.md](README.md) (архитектура, эксперименты, шпаргалки)
и [USAGE.md](USAGE.md) (как пользоваться панелью). Прочитай их перед изменениями.

## Сборка и запуск

- Собирается **только в Docker**: на хост-машине может не быть JDK 21 и Maven. `Dockerfile` общий, модуль задаётся `ARG MODULE`.
- Запуск: `docker compose up -d --build`, порты: панель 8090, Jaeger 16686, RabbitMQ 15672 (guest/guest), Postgres 15432 (lab/lab),
  order/inventory/billing на 18081/18082/18083.
- Пересборка после правок:
  - Java или `lab-common` → `docker compose up -d --build order-service inventory-service billing-service`;
  - `ui/index.html` → только обновить страницу: файл примонтирован в nginx;
  - `infra/nginx.conf` → `docker compose restart ui`.
- Схемы БД — в `*/src/main/resources/schema.sql`, применяются при каждом старте (`sql.init.mode: always`).
  Поэтому новые колонки добавляются через `alter table ... add column if not exists`, а не правкой `create table`.
- Проверяй изменения вживую: curl в API и панель в браузере. Юнит-тестов нет, так задумано.

## Устройство

- Java 21, Spring Boot 3.5, Resilience4j, spring-kafka, Micrometer Tracing → OTLP → Jaeger.
- `lab-common` — общий код: `LabEvent`, `Topics` (Rabbit), `KafkaSetup` (топики, DLT, lag, история),
  `EventBus` (публикация с подтверждением), `Chaos`, `DlqReplayController`. Общий конфиг — `lab-common.yml`;
  каждый сервис подключает его через `spring.config.import`.
- order:
  - `SyncFlow` — HTTP-цепочка, наивный и resilient клиенты, компенсация;
  - `AsyncFlow` — outbox, relay, сага.
- inventory и billing обрабатывают события из обоих брокеров одним обработчиком и **отвечают тем же транспортом**, через который получили событие.
- UI — один файл `ui/index.html` на ванильном JS, опрашивает `/api/state` раз в 1.5 с.
  Трасса берётся из Jaeger API через nginx-прокси `/jaeger/`.

## Намеренные «дыры» — не исправлять без просьбы

Это учебные сценарии, их показывают в экспериментах:

- **«Призрачный резерв».** Resilient-клиент по таймауту ставит заказу FAILED, а склад позже всё-таки резервирует товар.
  Это урок «таймаут ≠ отказ».
- inventory и billing публикуют ответ прямо из транзакции слушателя, **без outbox**. Это упрощение, оно описано в README.
- Компенсация в SYNC-режиме не повторяется при сбое.
- Kafka — один узел, replication factor 1; exactly-once не используется. Схема — at-least-once плюс идемпотентность через `processed_event`.

## Неочевидные решения — не ломать

- **Relay outbox — два отдельных `@Scheduled` метода** (Rabbit и Kafka), `spring.task.scheduling.pool.size: 2`.
  С одним общим потоком упавшая Kafka (до 3 с на попытку) задерживала события RabbitMQ: head-of-line blocking.
- Relay останавливается на первой ошибке, чтобы не нарушать порядок событий.
- В outbox сохраняется `traceparent`, а relay восстанавливает родительский span. Без этого сага рвётся на несколько трасс.
- `SyncFlow.post()` превращает `CancellationException` от JDK HttpClient в `ResourceAccessException`.
  Иначе таймаут не повторяется ретраем и не учитывается Circuit Breaker'ом.
- В inventory к счётчику дублей обращаемся через геттер `duplicates()`, а не через поле: бин обёрнут транзакционным CGLIB-прокси.
- Записи из Kafka DLT после переотправки **остаются в топике** (это лог). Что уже переотправлено, помнят группы `*-dlt-replay`.
  UI считает, сколько ждёт переотправки, по lag этих групп.
- Хаос «down» возвращает 503 на HTTP **и** останавливает контейнеры слушателей Rabbit и Kafka.
- `ObservationPredicate` в `LabCommonConfig` выкидывает из трассировки шум: scheduled-задачи, `/api/state`, `/chaos`, `/actuator`, `/api/reset`.
- nginx использует `resolver 127.0.0.11` и переменные в `proxy_pass`, чтобы не падать, когда сервис ещё не поднялся.
- Сброс Kafka делается через `deleteRecords`: топик нельзя очистить, как очередь, а offset'ы продолжают расти.

## Если что-то не работает

- Первый Kafka-заказ после старта занимает несколько секунд: прогреваются клиенты. Это нормально.
- Заказ завис в PENDING — посмотри DLQ/DLT в панели (кнопка «переотправить») и хаос-настройки сервисов.
- Сервис не стартует — `docker compose logs <service>`. Сервисы ждут healthy postgres, rabbitmq и kafka.
- Kafka не поднимается — проверь память Docker: у Kafka heap 512m, у сервисов `-Xmx256m`.

## Документация

При изменении поведения обновляй README.md и USAGE.md: эксперименты, тексты кнопок, разделы панели.
Тексты в панели и в документации должны совпадать.
