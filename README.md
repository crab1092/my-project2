# my-project — Distributed Worker Cluster Controller

Учебный проект на Go 1.22+ (только стандартная библиотека) демонстрирующий архитектуру **Controller → Agent → Worker** с автоскейлингом, балансировкой и самовосстановлением.

## Архитектура

```
┌─────────────┐     HTTP/JSON      ┌─────────────┐    HTTP/JSON      ┌─────────────┐
│  Client     │ ◄─────────────────► │ Controller  │ ◄──────────────► │   Agent     │
│  (curl)     │   /proxy, /status  │  :8080      │   /start,/stop   │  :9090      │
└─────────────┘                    └──────┬──────┘                  └──────┬──────┘
                                          │                                │
                                          │ 2s health checks               │
                                          ▼                                ▼
                                   ┌─────────────┐                 ┌─────────────┐
                                   │  Cluster    │                 │  Workers    │
                                   │  State      │                 │  :10000+    │
                                   │  (memory)   │                 │  /health    │
                                   └─────────────┘                 │  /work      │
                                                                    └─────────────┘
```

### Компоненты

| Компонент | Порт | Описание |
|-----------|------|----------|
| **Controller** | 8080 | Мозг кластера: хранит состояние, принимает регистрации, управляет скейлингом, проксирует запросы |
| **Agent** | 9090 | Запускает/останавливает воркеры на ноде, шлёт heartbeat каждые 3с |
| **Worker** | 10000–11000 | Полезная нагрузка: `/health` (200 OK), `/work` (CPU-нагрузка через Фибоначчи) |

### Взаимодействие

1. **Agent → Controller**: `POST /register` каждые 3 сек с списком своих реплик
2. **Controller → Agent**: `POST /start` и `POST /stop` для управления воркерами
3. **Client → Controller**: `GET /status`, `POST /scale`, `GET /proxy/*` (reverse proxy)

---

## API Ручки

### Controller (`:8080`)

| Метод | Путь | Описание |
|-------|------|----------|
| `GET` | `/status` | Состояние кластера (ноды, реплики, uptime) |
| `POST` | `/register` | Регистрация агента (внутренняя) |
| `POST` | `/scale` | Ручное масштабирование `{"replicas": N}` |
| `GET` | `/proxy/*` | Reverse proxy на живые реплики (round-robin) |

### Agent (`:9090`)

| Метод | Путь | Описание |
|-------|------|----------|
| `GET` | `/replicas` | Список реплик на этом агенте |
| `POST` | `/start` | Запуск реплики `{"replica_id": "...", "config": {...}}` |
| `POST` | `/stop` | Остановка реплики `{"replica_id": "...", "force": bool}` |

### Worker (`:10000+`)

| Метод | Путь | Описание |
|-------|------|----------|
| `GET` | `/health` | Health check (200 OK) |
| `GET` | `/work` | Нагрузка: `?n=10000` — считает Фибоначчи |

---

## Быстрый старт (локально)

```bash
# 1. Сборка
chmod +x build.sh
./build.sh

# 2. Запуск контроллера
./bin/controller --port 8080 --default-replicas 2 --worker-bin ./bin/worker

# 3. В другом терминале — агент
./bin/agent --port 9090 --controller localhost:8080 --worker-bin ./bin/worker

# 4. Дождитесь появления реплик со статусом running в /status, затем проверьте API
curl http://localhost:8080/status | jq
curl -X POST http://localhost:8080/scale -d '{"replicas":5}' -H "Content-Type: application/json"
curl http://localhost:8080/proxy/health
curl http://localhost:8080/proxy/work?n=20000
```

---

## Развёртывание на 3 ВМ (Production-like)

### Топология

| ВМ | Роль | Порты (внутренние) | Публичные порты |
|----|------|-------------------|-----------------|
| **VM1** | Controller + MinIO (S3) | 8080, 9000, 9001 | **8080** (только Controller) |
| **VM2** | Agent + Workers | 9090, 10000–11000 | — (закрыты ufw) |
| **VM3** | Agent + Workers | 9090, 10000–11000 | — (закрыты ufw) |

### 1. Поднятие MinIO на VM1 (S3 для config.json)

```bash
# Установка MinIO
wget https://dl.min.io/server/minio/release/linux-amd64/minio
chmod +x minio
sudo mv minio /usr/local/bin/

# Создание пользователя/данных
mkdir -p /opt/minio/data
export MINIO_ROOT_USER=admin
export MINIO_ROOT_PASSWORD=secret123

# Запуск (systemd рекомендуется для продакшена)
minio server /opt/minio/data --console-address ":9001" &

# Настройка mc (MinIO Client)
wget https://dl.min.io/client/mc/release/linux-amd64/mc
chmod +x mc
sudo mv mc /usr/local/bin/
mc alias set local http://localhost:9000 admin secret123

# Создание бакета и загрузка config.json
mc mb local/my-project-config
mc cp config.json local/my-project-config/config.json

# Получить presigned URL (действует 24ч)
mc share download --expire 24h local/my-project-config/config.json
# → https://vm1-ip:9000/my-project-config/config.json?X-Amz-...
```

**Запуск контроллера с S3.** Подставьте полный подписанный URL из вывода `mc share download`. Включите в URL адрес, доступный контроллеру.
```bash
./controller \
  --port 8080 \
  --default-replicas 2 \
  --s3-url "<PRESIGNED_URL>" \
  --worker-bin ./worker
```

### 2. Настройка UFW на VM2 и VM3 (закрываем всё кроме SSH и Controller)

```bash
# Базовые правила
sudo ufw default deny incoming
sudo ufw default allow outgoing
sudo ufw allow ssh

# Разрешаем входящие ТОЛЬКО от VM1 (Controller) на порт агента
sudo ufw allow from <VM1_IP> to any port 9090

# Воркеры (10000-11000) доступны ТОЛЬКО из локальной сети (для меж-VM связи)
sudo ufw allow from <VM1_IP> to any port 10000:11000 proto tcp

# Включение
sudo ufw enable
sudo ufw status numbered
```

> **Важно**: Controller на VM1 должен иметь доступ к агентам на VM2/VM3 (порт 9090) и к воркерам (10000-11000) для health checks и проксирования.

### 3. Запуск агентов на VM2 и VM3

```bash
# На каждой VM
./agent \
  --port 9090 \
  --controller <VM1_IP>:8080 \
  --advertise-host <IP_ЭТОЙ_ВМ> \
  --worker-bin ./worker
```

---

## 7 Сценариев для демонстрации (готовые curl)

### Сценарий 1: Старт кластера
```bash
# Дождаться целевого числа реплик (из config.json или --default-replicas)
curl -s http://<VM1_IP>:8080/status | jq '.replicas[] | {id, node_id, port, status}'
```

### Сценарий 2: Ручной Scale Up
```bash
curl -s -X POST http://<VM1_IP>:8080/scale \
  -H "Content-Type: application/json" \
  -d '{"replicas": 5}' | jq

# Дождаться пяти работающих реплик
curl -s http://<VM1_IP>:8080/status | jq '[.replicas[] | select(.status=="running")] | length'
```

### Сценарий 3: Ручной Scale Down
```bash
curl -s -X POST http://<VM1_IP>:8080/scale \
  -H "Content-Type: application/json" \
  -d '{"replicas": 2}' | jq
```

### Сценарий 4: Падение воркера (авто-восстановление)
```bash
# 1. Найти PID рабочего воркера
curl -s http://<VM1_IP>:8080/status | jq '.replicas[] | select(.status=="running") | {id, pid, node_id}'

# 2. Убить его на соответствующей VM (VM2 или VM3)
kill -9 <PID>

# 3. После следующей регистрации агента контроллер запустит замену
watch -n 1 'curl -s http://<VM1_IP>:8080/status | jq ".replicas[] | {id, status}"'
```

### Сценарий 5: Падение ноды (агента) — ресчедулинг
```bash
# 1. Остановить агент на VM2
pkill -f "agent --port 9090"

# 2. Контроллер пометит ноду offline примерно через 10 сек после последней регистрации
# 3. Реплики с VM2 переедут на VM3
watch -n 1 'curl -s http://<VM1_IP>:8080/status | jq ".nodes[] | {id, status}"'
watch -n 1 'curl -s http://<VM1_IP>:8080/status | jq ".replicas[] | {id, node_id, status}"'
```

### Сценарий 6: Ввод новой ноды
```bash
# На VM4 (новая) запустить агент
./agent --port 9090 --controller <VM1_IP>:8080 --advertise-host <VM4_IP> --worker-bin ./worker

# Контроллер увидит её через 3 сек (register)
# Новые реплики начнут балансироваться на неё (least-loaded)
watch -n 1 'curl -s http://<VM1_IP>:8080/status | jq ".nodes[] | {id, status}"'
```

### Сценарий 7: Автоскейлинг под нагрузкой
```bash
# Генерация нагрузки (hey или wrk)
# Установить hey: go install github.com/rakyll/hey@latest

# 1000 запросов, 50 параллельно на /proxy/work
hey -n 1000 -c 50 http://<VM1_IP>:8080/proxy/work?n=5000

# Следить за скейлингом (RPS/реплика > 50 → scale up)
watch -n 1 'curl -s http://<VM1_IP>:8080/status | jq ".replicas | length"'

# Остановить нагрузку → через время scale down до default-replicas
```

---

## Структура проекта

```
my-project/
├── go.mod                    # Модуль Go 1.22
├── config.json               # Пример S3-конфига
├── build.sh                  # Сборка под Linux amd64
├── README.md                 # Этот файл
├── cmd/
│   ├── controller/main.go    # Контроллер (порт 8080)
│   ├── agent/main.go         # Агент (порт 9090)
│   └── worker/main.go        # Воркер (порты 10000+)
└── internal/
    └── models/state.go       # Все структуры данных
```

---

## Переменные окружения и флаги

### Controller
| Флаг | По умолчанию | Описание |
|------|--------------|----------|
| `--port` | 8080 | HTTP порт |
| `--default-replicas` | 2 | Целевое кол-во реплик |
| `--s3-url` | "" | URL JSON-конфига в S3/MinIO |
| `--worker-bin` | ./worker | Имя бинарника в метаданных реплики |

### Agent
| Флаг | По умолчанию | Описание |
|------|--------------|----------|
| `--port` | 9090 | HTTP порт агента |
| `--controller` | (обязательный) | Адрес контроллера `host:port` |
| `--advertise-host` | localhost | IP-адрес или имя агента, доступное контроллеру. Для отдельной ВМ укажите её адрес |
| `--node-id` | агентский адрес с префиксом `agent-` | Уникальный идентификатор узла |
| `--worker-bin` | ./worker | Путь к бинарнику воркера |

### Worker
| Флаг | По умолчанию | Описание |
|------|--------------|----------|
| `--port` | (обязательный) | Порт воркера |

---

## Конфигурация

Контроллер читает из `config.json` минимальное число реплик, пороги и верхнюю границу автоскейлинга, интервалы проверки и настройки health check для новых воркеров. Порты слушателей и путь к исполняемому файлу воркера задаются флагами соответствующих процессов. Лимиты CPU и памяти в этой учебной реализации не применяются.

`POST /scale` меняет целевое число реплик. Процессы запускаются и останавливаются на следующей итерации контроллера. Поле `current_running` показывает число готовых реплик на момент запроса.

## Особенности реализации

- **Нет внешних зависимостей** — только Go stdlib
- **Thread-safe** — `sync.RWMutex` для кластерного состояния, `sync/atomic` для RPS/round-robin
- **Нет зомби-процессов** — `cmd.Wait()` в горутине после `Start()`
- **Graceful shutdown** — `signal.Notify` + `http.Server.Shutdown`
- **Балансировка** — least-loaded при создании реплик
- **Автоскейлинг** — RPS-based с гистерезисом (пороги 50/10)
- **S3 конфиг** — периодический опрос (30с) с фолбэком на дефолты

---

## Лицензия

MIT — учебный проект.