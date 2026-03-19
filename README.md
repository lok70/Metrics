# Сборщик метрик на Go

Это сервис, который:

1. Принимает метрики по TCP.
2. Складывает их в память.
3. Периодически пачкой пишет в TimescaleDB (PostgreSQL).
4. Отдает служебные метрики в Prometheus.
5. Показывает графики в Grafana.

## Формат сообщения

Каждая метрика отправляется в бинарном виде:

```text
[timestamp (8 байт)][длина имени (1 байт)][имя][value (8 байт)]
```

- `timestamp`: `int64`, время в наносекундах (Unix time).
- `длина имени`: от 1 до 255.
- `имя`: название метрики.
- `value`: `float64`.

## Что есть в проекте

- `cmd/metricsd` — основной сервер метрик.
- `cmd/loadgen` — генератор нагрузки (шлет тестовые метрики).
- `internal/protocol` — кодирование/декодирование бинарного формата.
- `internal/server` — TCP-сервер и обработка соединений.
- `internal/store` — потокобезопасное хранилище в памяти.
- `internal/persist` — фоновый flush в БД.
- `internal/monitoring` — метрики для Prometheus.

## Быстрый запуск через Docker

Запустить весь стек:

```bash
docker compose up --build -d
```

После запуска:

- TCP вход для метрик: `localhost:9000`
- Метрики приложения: `http://localhost:9100/metrics`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`
- Логин Grafana: `admin`
- Пароль Grafana: `admin`

## Что поднимает docker-compose

- `metricsd` — ваш сервер метрик.
- `loadgen` — тестовая нагрузка в `metricsd`.
- `timescaledb` — база для хранения метрик.
- `postgres_exporter` — метрики базы для Prometheus.
- `prometheus` — сбор и хранение метрик.
- `grafana` — графики и дашборды.

## Как увеличить или уменьшить нагрузку

В `docker-compose.yml`, сервис `loadgen`:

- `-workers` — сколько параллельных отправителей.
- `-rate` — сколько метрик в секунду всего.
- `-names` — список имен метрик.

После изменения:

```bash
docker compose up -d --build loadgen
```

## Как проверить, что всё работает

1. Проверить контейнеры:

```bash
docker compose ps
```

2. Проверить target'ы Prometheus:

Откройте `http://localhost:9090/targets` — у сервисов должен быть статус `UP`.

3. Проверить, что идут метрики:

Откройте `http://localhost:9090/graph` и выполните запрос:

```promql
rate(metricsd_metrics_received_total[1m])
```

Если значение больше 0, значит нагрузка идет.

## Полезные метрики приложения

- `metricsd_metrics_received_total` — сколько метрик принято.
- `metricsd_active_connections` — активные TCP-соединения.
- `metricsd_pending_metrics` — сколько метрик ждет записи в БД.
- `metricsd_flush_total` — сколько было flush-попыток.
- `metricsd_flush_errors_total` — сколько ошибок записи в БД.
- `metricsd_flush_duration_seconds` — время flush.

## Локальный запуск без Docker

Без БД:

```bash
go run ./cmd/metricsd -addr ":9000" -metrics-addr ":9100"
```

С БД:

```bash
go run ./cmd/metricsd \
  -addr ":9000" \
  -metrics-addr ":9100" \
  -dsn "postgres://metrics:metrics@localhost:5432/metrics?sslmode=disable" \
  -db-driver "pgx" \
  -table "metrics"
```

## Тесты

```bash
go test ./...
```
