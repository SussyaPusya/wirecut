# wirecut

Один бинарь на долгий поток. Клиент подключается к wirecut, wirecut держит соединение с живым upstream и по YAML-правилу меняет одно сообщение: задерживает, выбрасывает, подменяет или закрывает стрим. В одном процессе один протокол, флаг `-protocol`.

WebSocket по HTTP/1.1, gRPC поверх HTTP/2, MQTT 3.1.1, MQTT 5 и MQTT поверх WebSocket. Это не общий HTTP-прокси. HTTP/3 нет. Replay записанных сессий нет.

## Сборка

Нужен Go 1.25 (`go 1.25.0` в `go.mod`). Релизный бинарь без cgo, той же командой, что job `static` в [`.github/workflows/ci.yml`](.github/workflows/ci.yml):

```
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o wirecut ./cmd/wirecut
```

`wirecut version` печатает `wirecut 0.0.0`.

## proxy

`-listen` и `-protocol` обязательны. `-listen` и `-upstream` — это `host:port`, без схемы. Порта по умолчанию нет, порт `0` в `-listen` можно.

Пустой `-upstream` допустим у `websocket` и `grpc`. У `mqtt` и `mqtt-ws` без `-upstream` сразу код 2. Своего брокера в бинаре нет.

После bind первая строка stdout:

```
addr=127.0.0.1:54321
```

Это адрес, который открылся. Если в `-listen` стоял порт 0, клиент направляют сюда. До выхода на stdout больше ничего нет. Логи, `-print` и ошибки идут в stderr. `-print` по умолчанию `none`.

Остановка — SIGINT или SIGTERM. Процесс ждёт `-grace` (по умолчанию `5s`) и дописывает по строке на правило, в порядке файла:

```
rule=ws-third-504 fires=1
```

`-expect` повторяется: `-expect имя=число`. Сверка при выходе. Имени нет среди загруженных правил — код 2, до bind. Ноль срабатываний при ожидании 1 — код 1. Процесс сам сценарий не заканчивает, его останавливают сигналом.

### WebSocket

Upstream — локальный WebSocket-сервер. В примере он на `127.0.0.1:9000`. Правило [`testdata/rules/ws-third-504.yaml`](testdata/rules/ws-third-504.yaml) смотрит путь `/feed`, направление `upstream_to_client`, индекс 3: пауза `2s` и close `1011` с reason `504`. Сообщения 1 и 2 доходят до клиента, третье не пересылается.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9000 \
  -protocol websocket \
  -rules testdata/rules/ws-third-504.yaml \
  -print none \
  -expect ws-third-504=1
```

Клиент открывает `ws://` на адрес из `addr=` и путь `/feed`. Тот же путь уходит на upstream, пока не задан `-upstream-path`.

### gRPC

Upstream — локальный gRPC-сервер на `127.0.0.1:9000`, HTTP/2 без TLS. `-upstream-tls` по умолчанию выключен. Правило [`testdata/rules/grpc-third-504.yaml`](testdata/rules/grpc-third-504.yaml): `demo.v1.Events` / `Watch`, третье сообщение `upstream_to_client`, затем трейлеры `UNAVAILABLE` и `grpc-message` `504`. Сервис описан в [`testdata/proto/events.proto`](testdata/proto/events.proto). Правило срабатывает и без схемы. `-proto` нужен, чтобы `-print=messages` показывал protojson.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9000 \
  -protocol grpc \
  -rules testdata/rules/grpc-third-504.yaml \
  -expect grpc-third-504=1
```

### MQTT

Клиент подключается к wirecut, wirecut открывает второе TCP-соединение к брокеру. Флаг `-protocol mqtt` покрывает MQTT 3.1.1 и MQTT 5, отдельного флага версии нет. Правило [`testdata/rules/mqtt-third-504.yaml`](testdata/rules/mqtt-third-504.yaml) ловит третий PUBLISH темы `devices/+/state` от клиента к брокеру: drop и inject QoS 0 в `devices/err` с телом `{"error":"504"}`.

`127.0.0.1:1883` ниже — адрес брокера, который уже слушает у вас локально.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:1883 \
  -protocol mqtt \
  -rules testdata/rules/mqtt-third-504.yaml \
  -expect mqtt-third-504=1
```

### MQTT поверх WebSocket

`-protocol mqtt-ws`. Снаружи WebSocket, в одном бинарном сообщении один пакет MQTT. `-upstream` — `host:port` WebSocket-входа брокера. Путь клиента пересылается. Тесты ходят на `/mqtt`.

В `testdata/rules` файла для этого протокола нет. В правиле `match.protocol` равен `mqtt-ws`. [`testdata/rules/mqtt-third-504.yaml`](testdata/rules/mqtt-third-504.yaml) написан для `-protocol mqtt`.

Сохраните рядом, например как `mqtt-ws.yaml`:

```yaml
version: 1
rules:
  - name: mqttws-third-drop
    match:
      protocol: mqtt-ws
      topic: devices/+/state
      direction: client_to_upstream
      index: 3
    drop: true
```

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9001 \
  -protocol mqtt-ws \
  -rules mqtt-ws.yaml \
  -expect mqttws-third-drop=1
```

`127.0.0.1:9001` — WebSocket-порт того же локального брокера.

## Коды выхода

| Код | Когда |
| --- | --- |
| 0 | Пришли SIGINT или SIGTERM, прошёл `-grace`, каждый `-expect` сошёлся, при `-strict` (по умолчанию включён) счётчики oversize и skipped_qos2 нулевые |
| 1 | `-expect` не сошёлся, strict-счётчик ненулевой, повторный сигнал, перехваченная паника |
| 2 | Флаги, YAML, cleartext не на loopback, ошибка TLS, MQTT без `-upstream`, `tui` без терминала |
| 3 | `bind` не удался |

## check

`check` только читает YAML и выходит. Порт не слушает. Успех — код 0 и пустой stdout.

```
wirecut check -rules testdata/rules/ws-third-504.yaml
```

Повторите `-rules`, чтобы склеить файлы в порядке флагов. В файле `version: 1`. Неизвестный ключ — код 2. Файлы, которые команда отвергает, лежат в [`testdata/rules/invalid/`](testdata/rules/invalid/).

## tui

Те же флаги, что у `proxy`. Stdout должен быть терминалом. Без TTY код 2 и строка `tui requires a terminal`. `proxy` терминал не требует.

На экране список стримов и сообщения выбранного. `j`/`k` или стрелки, Enter выбирает, `q` выходит так же, как SIGTERM. С клавиатуры payload не меняется.

## ca

```
wirecut ca init [-home dir]
wirecut ca path [-home dir]
```

`init` создаёт `ca.pem` и `ca.key`, если их ещё нет. Ключ с правами `0600`. Каталог — `-home`, иначе `WIRECUT_HOME`, иначе `~/.wirecut`. stdout пустой. В stderr путь к `ca.pem` и строка про `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` и `SSL_CERT_FILE`. В системное хранилище CA не ставится.

`path` печатает путь к `ca.pem` в stdout и больше ничего.

`proxy -tls=mitm` создаёт те же `ca.pem` и `ca.key`, если их ещё нет. По умолчанию `-tls=off`.

## Форк

Форкните [github.com/SussyaPusya/wirecut](https://github.com/SussyaPusya/wirecut) и ведите ветку от `main`. Один срез — один pull request: одно поведение, которое можно проверить отдельно. Не присылайте общий HTTP MITM, HTTP/3 и replay сессий.

## Тесты

```
CGO_ENABLED=0 go test -count=1 -timeout 180s ./...
```

Гонки — команда из [`.github/workflows/ci.yml`](.github/workflows/ci.yml). В job стоит `CGO_ENABLED=1`: детектор гонок линкуется через cgo. Релизный бинарь по-прежнему `CGO_ENABLED=0`.

```
CGO_ENABLED=1 go test -race -count=1 -timeout 180s ./...
```

`-count=1` отключает кэш тестов. Таймаут пакета — 180 секунд.

В правилах `version: 1`. Стабильный контракт — CLI. Публичного Go API нет: каталога `pkg/` нет, тесты этого модуля импортируют `internal/`.

## Лицензия

Apache-2.0. Текст в [LICENSE](LICENSE).
