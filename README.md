# IoT Lab

Три приложения на Go имитируют датчики, принимают телеметрию по gRPC и проверяют правила. Контроллер передаёт `packet_id` в Rule Engine через RabbitMQ. Показания, состояние правил и алерты видны в MongoDB Compass. PostgreSQL хранит настройки правил.

```mermaid
flowchart TD
    simulator["Simulator"] -->|"показания по gRPC"| controller["IoT Controller"]
    controller -->|"запись показания и флага published"| mongo[("MongoDB")]
    mongo -->|"неотправленные показания для outbox"| controller
    controller -->|"публикация packet_id из outbox"| rabbit["RabbitMQ"]
    rabbit -->|"доставка packet_id"| engine["Rule Engine"]
    postgres[("PostgreSQL")] -->|"настройки правил при запуске"| engine
    mongo -->|"показание по packet_id"| engine
    engine -->|"состояние серии, алерт и флаг processed"| mongo
```

Rule Engine сохраняет изменения серии, алерт при срабатывании правила и отметку об обработке в одной транзакции MongoDB. Подтверждение RabbitMQ отправляется после её фиксации.

## Запуск

Нужны Docker с Compose V2 и, для просмотра данных, MongoDB Compass. Go нужен для локальной разработки, контейнеры сами собирают приложения.

```sh
make up
make smoke
```

`make up` поднимает контроллер, обработчик, PostgreSQL, MongoDB и RabbitMQ. `make smoke` запускает одноразовый симулятор, дожидается обработки и проверяет прирост **32 показания, 30 мгновенных алертов и 2 алерта за серию**. Перед проверкой останови фоновые симуляторы и дождись обработки ранее отправленных пакетов. Первый прогон лучше делать на чистом стенде. Если до этого запускалась случайная генерация, у устройства 42 могла остаться частичная серия, которая даст лишний алерт даже при пустой очереди. После штатно завершившегося фиксированного демо проверку можно повторить на тех же данных.

`make demo` отправляет ту же последовательность без проверки базы. Для непрерывной генерации можно отдельно указать число устройств и частоту в сообщениях в секунду с устройства.

```sh
docker compose run --build --rm simulator -devices=100 -rate=1
```

Симулятор идёт по устройствам по кругу. Частота целевая и зависит от времени ответа RPC. Остановить генерацию можно через Ctrl+C. `make down` останавливает окружение, данные сохраняются в Docker volumes.

| Компонент | Как открыть |
| --- | --- |
| MongoDB Compass | `mongodb://localhost:27017/iot?directConnection=true` |
| RabbitMQ Management | [localhost:15672](http://localhost:15672), `iot` / `iot` |
| gRPC | `localhost:50051`, включена server reflection |
| Prometheus | [localhost:9091](http://localhost:9091), профиль `monitoring` |
| Grafana | [IoT telemetry](http://localhost:3000/d/iot-telemetry), `admin` / `iot-demo`, профиль `monitoring` |
| Kibana | [localhost:5601](http://localhost:5601), профиль `logging` |

`make full` поднимает оба профиля. Grafana автоматически получает источник Prometheus и дашборд. После запуска демо открой Kibana → Discover и создай Data View `iot-logs-*` с полем времени `@timestamp`. Оно появится после первых записей Logstash в Elasticsearch. Фильтр `service: "rule-engine"` покажет срабатывания правил. Для проверки логов без ELK доступно `docker compose logs rule-engine`.

## Что показать в Compass

В базе `iot` открой `readings`, `alerts` и `rule_states`. Фильтр для показаний и алертов — `{ "device_id": 42 }`. У полностью обработанного показания оба флага, `published` и `processed`, будут `true`. Поле `packet_id` связывает алерт с исходным показанием.

| Правило | Условие | Результат |
| --- | --- | --- |
| `instant` | `A > 5` у устройства 42 | Алерт на каждый подходящий пакет |
| `streak` | 10 пакетов подряд с `A > 5` у устройства 42 | Один алерт на десятом пакете. Следующая серия начинается после `A <= 5` |

Сценарий демо отправляет серии `8 × 9`, `8 × 11` и `8 × 10`, разделённые значением `5`. Алерты по серии возникают на 20-м и 32-м пакетах. Сообщения остальных устройств не меняют счётчик устройства 42.

## Разработка

- `cmd/` — точки входа трёх приложений.
- `api/grpc/v1/` — контракт protobuf и сгенерированный Go-код.
- `internal/app` — сборка зависимостей и жизненный цикл.
- `internal/transport/` — gRPC handler и преобразование ошибок.
- `internal/usecases/` — сервисы, валидация и вычисление правил.
- `internal/data/repositories/` и `internal/infrastructure/brokers` — MongoDB, PostgreSQL и RabbitMQ.
- `internal/workers` — фоновая отправка outbox.

`go test ./...` проверяет граничные случаи правил и настоящий gRPC-вызов на сервере в памяти. Для изменения контракта установи `protoc`, `protoc-gen-go@v1.36.9`, `protoc-gen-go-grpc@v1.5.1` и вызови `make proto`. Описание решений и сценарий защиты находятся в [docs/report-draft.md](docs/report-draft.md).

Интеграционный тест MongoDB проверяет повторный приём, повторную доставку и сохранение длины серии между экземплярами обработчика. Для локального replica set из Compose его можно включить так.

```sh
IOT_TEST_MONGO_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' go test ./internal/data/repositories
```

## Два экземпляра Rule Engine

По умолчанию сохраняется одна очередь `iot.readings`. Дополнительный Compose-файл запускает два экземпляра обработчика. Контроллер выбирает очередь по формуле `(device_id - 1) % N`. В каждой очереди один активный consumer, который подтверждает сообщение после записи в MongoDB. При `N = 2` устройства 41 и 42 расходятся по разным очередям, а все пакеты каждого устройства остаются в одном потоке.

Если основной стенд уже запущен, дождись окончания обработки и останови его через `make down`. Запусти режим с двумя обработчиками под отдельным именем проекта, чтобы очереди и тома двух режимов были изолированы.

```bash
export COMPOSE_FILE=docker-compose.yml:docker-compose.scale.yml
export COMPOSE_PROJECT_NAME=iot-scale
make up
make smoke
```

Можно использовать `make full` вместо `make up`, чтобы увидеть метрики обоих экземпляров в Grafana и логи в Kibana. Добавление экземпляров разгружает обработку правил. Контроллер и его outbox остаются в одном экземпляре.

### Проверка независимости очередей

На работающем стенде `iot-scale` останови обработчик устройства 42. Запусти демонстрационный поток сначала для 41, затем для 42.

```bash
docker compose stop rule-engine-1
docker compose run --rm simulator -demo -demo-device-id=41 -rate=10
docker compose run --rm simulator -demo -demo-device-id=42 -rate=10
```

В RabbitMQ Management дождись, пока `iot.readings.p2.1` накопит 32 готовых сообщения. У `iot.readings.p2.0` очередь должна опустеть. В Compass последние показания устройства 41 будут с `processed: true`, а у устройства 42 будут `published: true` и `processed: false`. Алерты настроены только для 42.

```bash
docker compose start rule-engine-1
```

Очередь `iot.readings.p2.1` опустеет, и для устройства 42 появятся 30 мгновенных алертов и 2 алерта за серию. Дождись этого перед новым `make smoke`. После демонстрации:

```bash
make down
unset COMPOSE_FILE COMPOSE_PROJECT_NAME
```

Количество очередей фиксируется на время работы стенда. Для смены количества в одном окружении надо остановить приём и обработать накопившиеся пакеты до переключения. Разбиение сохраняет порядок публикации пакетов внутри очереди. Время измерения не используется для переупорядочивания пакетов.
