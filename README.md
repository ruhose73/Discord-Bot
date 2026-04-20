# Discord Webhook Fault-Tolerant Delivery System

Отказоустойчивый сервис отправки Discord-вебхуков на NestJS (Fastify) + RabbitMQ. Гарантирует доставку сообщений без потерь при рейтлимите Discord.

---

## Проблема

Discord применяет **канальный рейтлимит**: не более ~1 вебхука в ~1.2-секундном окне на канал. При пиковой нагрузке (например, волна регистраций) наивная отправка даёт 429-ошибки и **теряет сообщения**. Прокси-пул не поможет: рейтлимит применяется на канал, а не на IP-адрес отправителя.

Решение — буферизация через очередь с проактивным throttling и автоматическими retry.

### Особенность Discord rate limit

Discord возвращает заголовки `X-RateLimit-Remaining` / `X-RateLimit-Reset` только для **per-webhook bucket** (~120 запросов в минуту). Канальный лимит (2 сообщение в ~1 сек) заголовков **не имеет** — единственный сигнал о его превышении это `429` с телом `{ "retry_after": 1.162, "global": false }`. Именно поэтому проактивный cooldown строится по `sendIntervalMs`, а не по заголовкам.

---

## Архитектура

```
HTTP POST /webhook
        │
        ▼
[WebhookProducerService]  ──publishConfirm──▶  [webhook.exchange]
                                                        │
                                               routing key: webhook.queue
                                                        │
                                                        ▼
                                               [webhook.queue]  ◀────────────────────┐
                                                        │                            │
                                               prefetch: 1                          TTL expires
                                                        │                            │
                                                        ▼                            │
                                           [WebhookConsumerService]                  │
                                                        │                            │
                              ┌─────────────────────────┼──────────────┐             │
                              │                         │              │             │
                           2xx ✓                      429 / 5xx      400            │
                              │                         │              │             │
                           ACK                    publishConfirm  publishConfirm     │
                                                  + NACK          + ACK             │
                                                        │                            │
                                                        ▼                            │
                                              [webhook.retry.Xs]  ──────────────────┘
                                                                       (DLX → webhook.exchange)

                              400 / attempts exhausted
                                        │
                                        ▼
                                  [webhook.dlx]
```

---

## Топология RabbitMQ

| Имя | Тип | Назначение |
|---|---|---|
| `webhook.exchange` | direct | Точка входа и маршрутизации retry |
| `webhook.queue` | основная очередь | Все исходящие вебхуки |
| `webhook.retry.2s` | delay-очередь | TTL 2 сек, для коротких задержек (429, малый backoff) |
| `webhook.retry.10s` | delay-очередь | TTL 10 сек, для умеренных backoff |
| `webhook.retry.30s` | delay-очередь | TTL 30 сек, для длинных backoff |
| `webhook.dlx` | dead-letter очередь | Неисправимые ошибки и исчерпанные попытки |

Топология объявляется при старте приложения идемпотентно (`assertExchange` / `assertQueue`). Пересоздание безопасно.

### Как работают retry-очереди

Каждая retry-очередь настроена с `x-message-ttl` и `x-dead-letter-exchange = webhook.exchange`. Когда TTL истекает, RabbitMQ автоматически перекладывает сообщение обратно в `webhook.queue` — без cron-задач и таймеров в коде.

Нужная очередь выбирается по величине задержки: берётся минимальная очередь, чей TTL ≥ `delayMs`.

---

## Логика обработки сообщений

```
1. Взять одно сообщение из webhook.queue (prefetch: 1)

2. Проверить per-channel cooldown (in-memory Map)
   └─ Если канал на cooldown → sleep(cooldownMs) прямо в хэндлере
      За счёт prefetch: 1 RabbitMQ не доставит следующее сообщение во время сна.
      После пробуждения — сразу переходим к шагу 3, без re-queue.

3. Зарезервировать cooldown sendIntervalMs перед HTTP-запросом
   (следующее сообщение для этого канала не отправится раньше времени)

4. POST → Discord API (timeout 5 сек)

5. Ответ 2xx:
   └─ ACK ✓

6. Ответ 429:
   └─ Прочитать retry_after из тела ответа
   └─ Обновить cooldown канала на retry_after * 1000 мс
      (следующее сообщение из очереди поспит это время)
   └─ scheduleRetry(msg, delayMs) → retry-очередь

7. Ответ 400:
   └─ deadLetterMessage → ACK (без retry)

8. Ответ 5xx / сетевая ошибка (status = 0):
   └─ backoff = min(attemptCount * 2000, 30000) мс
   └─ scheduleRetry(msg, backoffMs)

scheduleRetry:
  └─ attemptCount < maxAttempts → retryMessage(attemptCount + 1, delayMs)
  └─ attemptCount >= maxAttempts → deadLetterMessage → ACK
```

### Матрица ошибок

| HTTP-статус | Действие | Retry? |
|---|---|---|
| 2xx | ACK | Нет |
| 400 | ACK + DLQ | Нет |
| 429 | NACK + retry-очередь (retry_after) | Да, до maxAttempts |
| 5xx | NACK + retry-очередь (exponential backoff) | Да, до maxAttempts |
| Сеть / timeout | NACK + retry-очередь (exponential backoff) | Да, до maxAttempts |
| Исчерпаны попытки | ACK + DLQ | Нет |

---

## Rate Limiting

### Проактивный cooldown (per-channel)

`WebhookConsumerService` держит in-memory `Map<webhookUrl, expireTimestamp>`. Перед каждой отправкой вычисляется остаток кулдауна:

```
cooldownMs = max(0, expireTimestamp - Date.now())
```

Если `cooldownMs > 0` — консьюмер **засыпает на это время прямо в хэндлере**. Сообщение остаётся in-flight (не ack и не nack), поэтому RabbitMQ не доставит следующее (`prefetch: 1`). После пробуждения отправка происходит немедленно — без round-trip в retry-очередь.

Cooldown устанавливается **до** HTTP-запроса на величину `sendIntervalMs`. Это гарантирует, что следующее сообщение не пойдёт раньше установленного интервала, даже если текущий HTTP-запрос вернётся быстро.

### Реактивный cooldown (после 429)

Если Discord вернул 429, `retry_after` из тела ответа перезаписывает текущий cooldown:

```
setCooldown(webhookUrl, retry_after * 1000)
scheduleRetry(msg, retry_after * 1000)
```

Следующее сообщение из очереди увидит этот cooldown и поспит нужное время. Само 429-сообщение уйдёт в retry-очередь и вернётся когда cooldown уже истечёт.

### Пример: 3 сообщения, нет 429

```
t=0ms      A: cooldown=0, setCooldown(1300ms), POST → delivered ✓, ack
t=200ms    B: cooldown=1100ms → sleep(1100ms)
t=1300ms   B: setCooldown(1300ms), POST → delivered ✓, ack
t=1500ms   C: cooldown=1100ms → sleep(1100ms)
t=2600ms   C: POST → delivered ✓, ack
```

3 сообщения за ~2.6 сек. Ни одного 429.

### Пример: 5 сообщений, один 429

```
t=0ms      A: cooldown=0 → POST → delivered ✓, ack
t=200ms    B: cooldown=1100ms → sleep(1100ms)
t=1300ms   B: POST → 429, retry_after=1.18s
           setCooldown(1180ms), publishConfirm(B, retry.2s), nack(B)
t=1300ms   C: cooldown=1180ms → sleep(1180ms)
t=2480ms   C: POST → delivered ✓, ack
           ...
t=3300ms   B возвращается из retry.2s в webhook.queue
           обрабатывается в свою очередь → delivered ✓
```

5 сообщений доставлены, ни одно не потеряно.

### Пример: большая пачка (90 сообщений)

При `sendIntervalMs=1300ms` без 429:

```
msg 1  → t=0s
msg 2  → t=1.3s
msg 3  → t=2.6s
...
msg 90 → t=116s   (~4 крон-цикла по 30 сек)
```

Это физическое ограничение Discord: 90 сообщений нельзя доставить быстрее чем за ~116 сек при лимите канала. Система корректно накапливает их в `webhook.queue` и доставляет в порядке поступления без потерь.

### Почему `prefetch: 1` обязателен

При `prefetch: 1` консьюмер не берёт следующее сообщение до ACK/NACK текущего. Это физически ограничивает параллелизм — именно через это реализован sleep-based throttling. Без `prefetch: 1` следующее сообщение было бы доставлено во время сна и отправилось бы без cooldown.

### Ограничение: одиночный экземпляр

Cooldown хранится в памяти (`Map`), поэтому корректно работает только при запуске **одного экземпляра** консьюмера. При горизонтальном масштабировании каждый инстанс видит только свои отправки и не знает о чужих — суммарный темп превысит лимит канала.

Для поддержки нескольких реплик cooldown нужно вынести в **Redis**: атомарно брать distributed lock на ключ `cooldown:{webhookUrl}` с TTL = `sendIntervalMs`.

---

## Гарантии доставки

- **`publishConfirm`** при публикации — метод ждёт broker-ACK прежде чем вернуть управление. Сообщение не потеряется при обрыве соединения в момент публикации.
- **NACK отправляется только после** того, как `publishConfirm` подтвердил копию в retry-очереди. Если процесс упадёт между publish и NACK — сообщение останется в оригинальной очереди.
- **ACK в DLQ** — то же самое: сначала `publishConfirm` в `webhook.dlx`, затем ACK оригинала.
- **`durable: true`** на всех очередях и `persistent: true` на всех сообщениях — данные переживают перезапуск RabbitMQ.

---

## Структура проекта

```
src/
├── clients/
│   ├── amqp/                       # AMQP-клиент (reconnect, publish, consume, ack/nack)
│   │   ├── amqp.client.ts
│   │   ├── amqp.constants.ts       # Имена exchange/queue, уровни retry
│   │   ├── amqp.module.ts
│   │   └── dto/webhook-message.dto.ts
│   └── discord/                    # HTTP-клиент для Discord API
│       ├── discord.client.ts       # fetch + timeout + парсинг rate-limit заголовков
│       ├── discord.module.ts
│       └── dto/
│           ├── discord-webhook-payload.dto.ts
│           └── discord-webhook-result.dto.ts
├── config/                         # Конфиги (read-only)
│   ├── amqp.config.ts
│   ├── webhook.config.ts           # sendIntervalMs, maxAttempts, webhookUrl
├── modules/
│   ├── health/                     # GET /health — liveness probe
│   ├── webhook-producer/
│   │   ├── webhook-producer.service.ts   # enqueue() + @Cron batch-симулятор
│   │   └── dto/publish-webhook.dto.ts
│   └── webhook/                    # Консьюмер и управление топологией
│       ├── webhook-consumer.service.ts   # Основная логика обработки
│       ├── webhook-queue.service.ts      # Топология + publish/retry/dlq helpers
│       └── webhook.module.ts
├── env.validation.ts               # Валидация env-переменных при старте
└── main.ts
```

---

## Конфигурация

| Переменная | Описание | По умолчанию |
|---|---|---|
| `PORT` | HTTP-порт приложения | — |
| `AMQP_PROTOCOL` | `amqp` или `amqps` | `amqp` |
| `AMQP_HOST` | Хост RabbitMQ | `localhost` |
| `AMQP_PORT` | Порт RabbitMQ | — |
| `AMQP_USERNAME` | Логин | `guest` |
| `AMQP_PASSWORD` | Пароль | `guest` |
| `AMQP_VHOST` | Virtual host | `/` |
| `AMQP_HEARTBEAT` | Heartbeat в секундах | `60` |
| `AMQP_RECONNECT_DELAY` | Задержка между попытками переподключения (мс) | `1000` |
| `AMQP_MAX_RECONNECT_ATTEMPTS` | Макс. попыток переподключения | `10` |
| `DISCORD_WEBHOOK_URL` | URL Discord-вебхука для Cron-симулятора | тестовый URL |
| `WEBHOOK_SEND_INTERVAL_MS` | Минимальный интервал между отправками на один канал (мс). Рекомендуется 1300 для исключения 429 | `500` |
| `WEBHOOK_DEFAULT_RETRY_DELAY_MS` | Задержка retry при отсутствии Retry-After | `5000` |
| `WEBHOOK_MAX_ATTEMPTS` | Максимальное количество попыток доставки | `5` |

---

## Запуск

### Docker Compose (рекомендуется)

1. Скопируйте файл переменных окружения:

```bash
cp .env.example .env
```

2. Укажите свой Discord webhook URL в `.env`:

```env
DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/<id>/<token>
```

3. Запустите сервисы:

```bash
docker compose up -d
```

Это поднимет два контейнера:
- **`discord-rabbitmq`** — RabbitMQ с management UI на `http://localhost:15672` (логин: `guest` / `guest`)
- **`discord-app`** — NestJS-приложение`

Приложение стартует автоматически после того, как RabbitMQ пройдёт healthcheck.

4. Остановить:

```bash
docker compose down
```

Чтобы также удалить volume с данными RabbitMQ:

```bash
docker compose down -v
```

---

### Локальный запуск (без Docker)

Убедитесь, что RabbitMQ запущен на `localhost:5672`, затем:

```bash
npm install
npm run start:dev
```

---

## API

### `POST /webhook`

Ставит вебхук в очередь. Возвращает `202 Accepted` немедленно — доставка асинхронная.

```json
{
  "webhookUrl": "https://discord.com/api/webhooks/123456789/token",
  "payload": {
    "embeds": [
      {
        "title": "New User Registration",
        "description": "User `3fa85f64-...` has successfully registered.",
        "color": 5763207,
        "footer": { "text": "Message 1/1" }
      }
    ]
  }
}
```

### `GET /health`

Liveness probe. Возвращает `200 OK`.

---

## Cron-симулятор

`WebhookProducerService` каждые 30 секунд публикует случайный батч от 1 до 60 сообщений с имитацией регистраций пользователей. Используется для воспроизведения пиковой нагрузки и проверки throttling в действии. URL берётся из `DISCORD_WEBHOOK_URL`.

---

## Стек

- **Runtime:** Node.js 20.x, TypeScript 5.x
- **Framework:** NestJS
- **Message Broker:** RabbitMQ (amqplib)
