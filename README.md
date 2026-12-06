# IoT Lab

Три приложения на Go имитируют датчики, принимают телеметрию по gRPC и проверяют правила. Контроллер передаёт показания в Rule Engine через RabbitMQ. Показания, состояние правил и алерты видны в MongoDB Compass. PostgreSQL хранит настройки правил.

```mermaid
flowchart TD
    simulator["Simulator"] -->|"показания по gRPC"| controller["IoT Controller"]
    controller -->|"запись показания и флага published"| mongo[("MongoDB")]
    mongo -->|"неотправленные показания для outbox"| controller
    controller -->|"публикация JSON-пакета из outbox"| rabbit["RabbitMQ"]
    rabbit -->|"доставка показания и packet_id"| engine["Rule Engine"]
    postgres[("PostgreSQL")] -->|"настройки правил при запуске"| engine
    mongo -->|"сохранённое показание по packet_id"| engine
    engine -->|"состояние серии, алерт и флаг processed"| mongo
    compass["Compass"] -->|"просмотр данных"| mongo
```

Контроллер публикует пакет целиком: `packet_id`, `device_id`, `a` и `observed_at`. При обработке Rule Engine по `packet_id` обращается к сохранённому показанию. При необходимости он меняет состояние серии и записывает алерт, а отметку об обработке сохраняет в той же транзакции MongoDB. ACK отправляет после коммита.

```mermaid
flowchart TD
    controller["IoT Controller"] -. "метрики" .-> prometheus["Prometheus"]
    engine["Rule Engine"] -. "метрики" .-> prometheus
    prometheus --> grafana["Grafana"]
    controller -. "логи" .-> elk["ELK"]
    engine -. "логи" .-> elk
    mongo["MongoDB"] -. "логи" .-> elk
```

## Запуск

Нужны Docker с Compose V2 и, для просмотра данных, MongoDB Compass. Go нужен для локальной разработки, контейнеры сами собирают приложения.

```sh
make up
make smoke
```

`make up` поднимает контроллер, обработчик, PostgreSQL, MongoDB и RabbitMQ. `make smoke` запускает одноразовый симулятор, дожидается обработки и проверяет, что в базе прибавилось **33 показания, 30 мгновенных алертов и 2 алерта за серию**. Первый пакет сбрасывает предыдущую серию устройства 42. Smoke можно повторять на той же базе. Перед запуском остановите фоновые симуляторы и дождитесь обработки ранее принятых пакетов, включая очередь и outbox.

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

`make full` поднимает оба профиля. Grafana автоматически получает источник Prometheus и дашборд. Когда Logstash запишет первые логи в Elasticsearch, откройте Kibana → Discover и создайте Data View `iot-logs-*` с полем времени `@timestamp`. Фильтр `service: "rule-engine"` покажет срабатывания правил, а `service: "mongo"` — логи MongoDB. Без ELK логи Rule Engine доступны через `docker compose logs rule-engine`, а логи MongoDB — через `docker compose exec mongo tail -n 40 /var/log/iot-mongo/mongod.jsonl`.

## Что показать в Compass

В базе `iot` откройте `readings`, `alerts` и `rule_states`. Фильтр для показаний и алертов — `{ "device_id": 42 }`. У полностью обработанного показания оба флага, `published` и `processed`, будут `true`. Поле `packet_id` связывает алерт с исходным показанием.

| Правило | Условие | Результат |
| --- | --- | --- |
| `instant` | `A > 5` у устройства 42 | Алерт на каждый подходящий пакет |
| `streak` | 10 пакетов подряд с `A > 5` у устройства 42 | Один алерт на десятом пакете. Следующая серия начинается после `A <= 5` |

Первый пакет демо имеет значение `5` и сбрасывает серию. Дальше симулятор отправляет три серии со значением `8` по 9, 11 и 10 пакетов, разделяя их пакетами со значением `5`. Алерты по серии возникают на 21-м и 33-м пакетах. Сообщения остальных устройств не меняют счётчик устройства 42.

## Разработка

- `cmd/` — точки входа трёх приложений.
- `api/grpc/v1/` — контракт protobuf и сгенерированный Go-код.
- `internal/app` — сборка зависимостей и жизненный цикл.
- `internal/transport/` — gRPC handler и преобразование ошибок.
- `internal/usecases/` — сервисы, валидация и вычисление правил.
- `internal/data/repositories/` и `internal/infrastructure/brokers` — MongoDB, PostgreSQL и RabbitMQ.
- `internal/workers` — фоновая отправка outbox.

`go test ./...` проверяет граничные случаи правил и настоящий gRPC-вызов на сервере в памяти. Для изменения контракта установите `protoc`, `protoc-gen-go@v1.36.9`, `protoc-gen-go-grpc@v1.5.1` и выполните `make proto`. Описание решений и сценарий защиты находятся в [docs/report-draft.md](docs/report-draft.md).

Интеграционный тест MongoDB проверяет повторный приём, повторную доставку и сохранение длины серии между экземплярами обработчика. Для локального replica set из Compose его можно включить так.

```sh
IOT_TEST_MONGO_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' go test ./internal/data/repositories
```

## Два контроллера и два экземпляра Rule Engine

По умолчанию сохраняется одна очередь `iot.readings`. Дополнительный Compose-файл запускает две точки приёма gRPC и два экземпляра обработчика. Оба контроллера пишут показания в общую MongoDB. На `controller-1` outbox отключён, поэтому публикует только `controller`. Издатель выбирает очередь по формуле `(device_id - 1) % N`. В каждой очереди один активный consumer, который подтверждает сообщение после записи в MongoDB. При `N = 2` устройства 41 и 42 расходятся по разным очередям, а все пакеты каждого устройства остаются в одном потоке.

Если основной стенд уже запущен, дождитесь окончания обработки и остановите его через `make down`. Запустите режим с двумя обработчиками под отдельным именем проекта, чтобы очереди и тома двух режимов были изолированы.

```bash
export COMPOSE_FILE=docker-compose.yml:docker-compose.scale.yml
export COMPOSE_PROJECT_NAME=iot-scale
make up
make smoke
```

Можно использовать `make full` вместо `make up`, чтобы увидеть метрики обоих контроллеров и обоих экземпляров Rule Engine в Grafana, а также логи в Kibana. С хоста основной контроллер доступен на `localhost:50051`, второй — на `localhost:50052`. Симулятор внутри Compose по умолчанию обращается к первому. Для второго укажите `-target=controller-1:50051`. Балансировка входящих RPC и автоматическое переключение издателя не настроены. Если основной контроллер остановлен, второй может принимать и сохранять показания. Публикация возобновится после возвращения основного.

### Проверка независимости очередей

На работающем стенде `iot-scale` дождитесь опустошения обеих очередей. Остановите обработчик устройства 42 и запустите демонстрационный поток для устройства 41 через второй контроллер, затем для устройства 42 через первый.

```bash
docker compose stop rule-engine-1
docker compose run --rm simulator -demo -demo-device-id=41 -target=controller-1:50051 -rate=10
docker compose run --rm simulator -demo -demo-device-id=42 -rate=10
```

В RabbitMQ Management дождитесь, пока `iot.readings.p2.1` накопит 33 готовых сообщения. Очередь `iot.readings.p2.0` должна опустеть. В Compass последние показания устройства 41 будут с `processed: true`, а у устройства 42 будут `published: true` и `processed: false`. Алерты настроены только для устройства 42.

```bash
docker compose start rule-engine-1
```

Очередь `iot.readings.p2.1` опустеет, и для устройства 42 появятся 30 мгновенных алертов и 2 алерта за серию. Дождитесь этого перед новым `make smoke`. После демонстрации остановите стенд.

```bash
make down
unset COMPOSE_FILE COMPOSE_PROJECT_NAME
```

Количество очередей фиксируется на время работы стенда. Для смены количества в одном окружении надо остановить приём и обработать накопившиеся пакеты до переключения. Разбиение сохраняет порядок публикации пакетов внутри очереди. Время измерения не используется для переупорядочивания пакетов.