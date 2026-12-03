## ASYNC NOTIFICATION SERVICE — АСИНХРОННЫЙ СЕРВИС УВЕДОМЛЕНИЙ
**Отказоустойчивый микросервис фоновой доставки уведомлений на Go** — построен на базе паттерна Worker Pool с буферизированной очередью, гарантией доставки (Crash Recovery + Retry Policy), идемпотентностью и хранением состояний в PostgreSQL

---

## ОПИСАНИЕ ПРОЕКТА
Сервис принимает запросы на отправку уведомлений и обрабатывает их асинхронно в фоновом режиме, не блокируя клиентские HTTP-соединения:

- **Конкурентная обработка (Worker Pool):** пул из настраиваемого числа горутин-воркеров (`WORKERS_COUNT`) читает задачи из буферизированного канала (`chan int64`) и параллельно выполняет доставку с контролем завершения через `sync.WaitGroup`;
- **Восстановление после сбоев (Crash Recovery):** классическая проблема очередей в памяти (in-memory channels) — потеря задач при перезапуске процесса. При старте сервис автоматически сканирует PostgreSQL (`SELECT id FROM notifications WHERE status = 'queued'`), заново загружает все недоотправленные уведомления в канал воркеров и гарантированно доводит их до доставки;
- **Повторные попытки (Retry Policy):** при временной ошибке шлюза доставки воркер выполняет до 3 повторных попыток с нарастающей задержкой (Exponential Backoff), фиксируя счётчик попыток (`attempts`) и переводя задачу в статус `failed` с сохранением текста ошибки (`last_error`) при исчерпании лимита;
- **Идемпотентность (`Idempotency-Key`):** поддержка заголовка `Idempotency-Key` и уникального индекса в БД защищает от повторной отправки дубликатов при сетевых ретраях клиента;
- **Надёжность и тестирование:** ограничение размера тела запроса (`1 MB`), структурированное JSON-логирование (`log/slog`), **Graceful Shutdown** (остановка HTTP-сервера и ожидание завершения текущих задач воркерами) и юнит-тесты воркер-пула с моками.

---

## СТЕК ТЕХНОЛОГИЙ
- **Язык:** Go 1.23 (`net/http`, `pgx/v5`, `sync`, `log/slog`)
- **База данных:** PostgreSQL 16
- **Инфраструктура:** Docker, Docker Compose (multi-stage build)
- **Тестирование:** стандартный пакет `testing` + моки хранилища и шлюза отправки

---

## БЫСТРЫЙ СТАРТ

#### 1. Клонирование репозитория:
```sh
git clone https://github.com/safarov-nm/go-notification-service.git
cd go-notification-service
```

#### 2. Сборка и запуск контейнеров:
```sh
docker compose up --build
```
*(При сборке автоматически запускаются юнит-тесты `go test -v ./...`, применяются SQL-миграции PostgreSQL и поднимается API на порту `8082`)*

#### 3. Конфигурация (переменные окружения в `docker-compose.yml`):
- `DATABASE_URL` — строка подключения к PostgreSQL;
- `WORKERS_COUNT` — количество параллельных фоновых воркеров (по умолчанию `4`);
- `DELIVERY_DELAY` — время имитации отправки одного уведомления (по умолчанию `15s`).

#### 4. Остановка сервисов:
```sh
# Остановка контейнеров
docker compose down

# Остановка с полной очисткой данных БД
docker compose down -v
```

---

## API ЭНДПОИНТЫ

| Метод | Путь | Описание |
| :--- | :--- | :--- |
| **`GET`** | `/health` | Проверка работоспособности сервиса (Healthcheck) |
| **`POST`** | `/notifications` | Постановка нового уведомления в очередь (поддерживает `Idempotency-Key`) |
| **`GET`** | `/notifications` | Получение списка всех уведомлений (последние 100 записей) |
| **`GET`** | `/notifications/{id}` | Получение статуса и деталей конкретного уведомления по ID |

---

## ПРИМЕРЫ РАБОТЫ С API

#### 1. Постановка уведомления в очередь и защита от дублей (`POST /notifications`)

**Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://localhost:8082/notifications" `
  -Method Post `
  -Headers @{"Idempotency-Key"="order-101"} `
  -ContentType "application/json" `
  -Body '{"recipient":"user@yandex.ru","message":"Order #101 is ready"}'
```

**Linux / macOS (curl):**
```sh
curl -X POST http://localhost:8082/notifications \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-101" \
  -d '{"recipient":"user@yandex.ru","message":"Order #101 is ready"}'
```

**Ответ (`202 Accepted`):**
```json
{
  "id": 1,
  "idempotency_key": "order-101",
  "recipient": "user@yandex.ru",
  "message": "Order #101 is ready",
  "status": "queued",
  "attempts": 0,
  "created_at": "2026-12-03T22:40:00Z"
}
```
*(Повторный запрос с тем же заголовком `Idempotency-Key: order-101` вернёт существующую запись с кодом `200 OK` без создания дубликата)*

#### 2. Проверка статуса конкретного уведомления (`GET /notifications/{id}`)

**Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://localhost:8082/notifications/1"
```

**Linux / macOS (curl):**
```sh
curl http://localhost:8082/notifications/1
```

**Ответ после доставки (`200 OK`):**
```json
{
  "id": 1,
  "idempotency_key": "order-101",
  "recipient": "user@yandex.ru",
  "message": "Order #101 is ready",
  "status": "sent",
  "attempts": 1,
  "created_at": "2026-12-03T22:40:00Z",
  "sent_at": "2026-12-03T22:40:15Z"
}
```

#### 3. Получение списка всех уведомлений (`GET /notifications`)

**Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://localhost:8082/notifications"
```

**Linux / macOS (curl):**
```sh
curl http://localhost:8082/notifications
```

#### 4. Проверка восстановления очереди при перезапуске (Crash Recovery)
1. Создайте уведомление с новым ключом (`Idempotency-Key: crash-test`), оно получит статус `queued`.
2. Пока не истекли 15 секунд доставки, перезапустите контейнер API:
   ```sh
   docker compose restart api
   ```
3. При старте сервис автоматически вычитает зависшую запись из PostgreSQL (в логах появится `recovered queued notifications from database`), заново поставит её в канал воркеров и доведёт до статуса `sent`.

---

## СТРУКТУРА ПРОЕКТА

```text
go-notification-service/
├── cmd/
│   └── server/
│       └── main.go                  # Точка входа, инициализация воркеров и Graceful Shutdown
├── internal/
│   ├── handler/
│   │   └── notification.go          # HTTP-обработчики, валидация и обработка Idempotency-Key
│   ├── service/
│   │   ├── notification.go          # Бизнес-логика, Worker Pool, Retry-политика и Crash Recovery
│   │   └── notification_test.go     # Юнит-тесты воркер-пула, ретраев и идемпотентности
│   └── repository/
│       └── postgres.go              # Работа с PostgreSQL (pgxpool)
├── migrations/
│   └── 001_init.sql                 # SQL-схема таблицы notifications
├── Dockerfile                       # Multi-stage сборка с прогоном тестов
└── docker-compose.yml               # Оркестрация сервиса и PostgreSQL
```
