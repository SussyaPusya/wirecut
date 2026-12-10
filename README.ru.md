# wirecut

wirecut — один бинарь на один долгий поток. Клиент подключается к wirecut. wirecut держит соединение с upstream, и YAML-правило меняет сообщение в этом потоке.

Протокол задаёт `-protocol`. `websocket` — WebSocket поверх HTTP/1.1. `grpc` — gRPC поверх HTTP/2. `mqtt` — MQTT 3.1.1 и MQTT 5 по TCP. `mqtt-ws` — один пакет MQTT в одном бинарном сообщении WebSocket. Команды: `proxy`, `tui`, `check`, `ca`, `version`.

[English](README.md)

## Примеры

Нужен Go 1.25 (`go 1.25.0` в `go.mod`). Релизный бинарь собирает job `static` в [`.github/workflows/ci.yml`](.github/workflows/ci.yml):

```
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o wirecut ./cmd/wirecut
```

`wirecut version` печатает `wirecut 0.0.0`.

`-listen` и `-protocol` обязательны. `-listen` и `-upstream` — это `host:port`, без схемы. Порт берётся из флага. Порт `0` в `-listen` допустим. После bind первая строка stdout — адрес, который открылся. Один запуск с портом `0` напечатал:

```
addr=127.0.0.1:39275
```

До остановки на stdout больше ничего нет. Логи, `-print` и ошибки идут в stderr. `-print` по умолчанию `none`. Если stderr — терминал, логи текстовые. Иначе json.

Пустой `-upstream` допустим у `websocket` и `grpc`. У `mqtt` и `mqtt-ws` без `-upstream` код 2 и строка `mqtt requires -upstream`. MQTT открывает соединение к брокеру из `-upstream`.

Остановка — SIGINT или SIGTERM. Процесс ждёт открытые потоки не дольше `-grace` (по умолчанию `5s`) и дописывает по строке на правило, в порядке файла:

```
rule=ws-third-504 fires=1
```

`-expect` повторяется: `-expect имя=число`. Сверка при выходе. Имени нет среди загруженных правил — код 2, до bind. Число не сошлось — код 1. Процесс сам сценарий не заканчивает, его останавливают сигналом.

### WebSocket

В примере upstream — WebSocket-сервер, который уже слушает `127.0.0.1:9000`. [`testdata/rules/ws-third-504.yaml`](testdata/rules/ws-third-504.yaml) смотрит путь `/feed`, направление `upstream_to_client`, индекс 3: пауза `2s` и close `1011` с reason `504`. Сообщения 1 и 2 доходят до клиента.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9000 \
  -protocol websocket \
  -rules testdata/rules/ws-third-504.yaml \
  -print none \
  -expect ws-third-504=1
```

Клиент открывает `ws://` на адрес из строки `addr=` и путь `/feed`. Этот путь уходит на upstream, пока его не заменит `-upstream-path`. Если в `-upstream-path` нет query, query клиента сохраняется.

### gRPC

В примере upstream — gRPC-сервер на `127.0.0.1:9000`, HTTP/2 без TLS. `-upstream-tls` по умолчанию выключен. [`testdata/rules/grpc-third-504.yaml`](testdata/rules/grpc-third-504.yaml): `demo.v1.Events` / `Watch`, третье сообщение `upstream_to_client`, затем трейлеры `UNAVAILABLE` и `grpc-message` `504`. Сервис описан в [`testdata/proto/events.proto`](testdata/proto/events.proto). Правило срабатывает и без схемы. `-proto` нужен, чтобы `-print=messages` показывал protojson.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9000 \
  -protocol grpc \
  -rules testdata/rules/grpc-third-504.yaml \
  -expect grpc-third-504=1
```

### MQTT

Клиент подключается к wirecut, wirecut открывает второе TCP-соединение к брокеру. `-protocol mqtt` покрывает MQTT 3.1.1 и MQTT 5, отдельного флага версии нет. [`testdata/rules/mqtt-third-504.yaml`](testdata/rules/mqtt-third-504.yaml) ловит третий PUBLISH темы `devices/+/state` от клиента к брокеру: пауза `2s`, drop и inject QoS 0 в `devices/err` с телом `{"error":"504"}`.

`127.0.0.1:1883` ниже — брокер, который уже слушает.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:1883 \
  -protocol mqtt \
  -rules testdata/rules/mqtt-third-504.yaml \
  -expect mqtt-third-504=1
```

### MQTT поверх WebSocket

`-protocol mqtt-ws`. Снаружи WebSocket. В одном бинарном сообщении один пакет MQTT. `-upstream` — `host:port` WebSocket-входа брокера. Путь клиента пересылается так же, как у WebSocket, включая `-upstream-path`. Тесты ходят на `/mqtt`.

В `testdata/rules` файла для этого протокола нет. В правиле `match.protocol` равен `mqtt-ws`. [`testdata/rules/mqtt-third-504.yaml`](testdata/rules/mqtt-third-504.yaml) написан для `-protocol mqtt`.

Сохраните текст ниже как `mqtt-ws.yaml`. `wirecut check -rules mqtt-ws.yaml` завершается с кодом 0.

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

`127.0.0.1:9001` ниже — WebSocket-порт брокера, который уже слушает.

```
wirecut proxy \
  -listen 127.0.0.1:0 \
  -upstream 127.0.0.1:9001 \
  -protocol mqtt-ws \
  -rules mqtt-ws.yaml \
  -expect mqttws-third-drop=1
```

### check

`check` читает YAML и выходит. Порт не открывает. Успех — код 0 и пустой stdout.

```
wirecut check -rules testdata/rules/ws-third-504.yaml
```

Повторите `-rules`, чтобы склеить файлы в порядке флагов. В файле `version: 1`. Неизвестный ключ — код 2. Файлы, которые команда отвергает, лежат в [`testdata/rules/invalid/`](testdata/rules/invalid/).

### tui

Флаги те же, что у `proxy`. Stdout должен быть терминалом. Без TTY код 2 и строка `tui requires a terminal`. `proxy` работает с перенаправленным stdout.

На экране список стримов и сообщения выбранного. `j`/`k` или стрелки двигают курсор. Enter или вправо выбирает стрим. Влево или esc возвращает к списку. `q` или ctrl+c останавливает процесс так же, как SIGTERM. С клавиатуры payload не меняется.

### ca

```
wirecut ca init [-home dir]
wirecut ca path [-home dir]
```

`init` создаёт `ca.pem` и `ca.key`, если их ещё нет. Ключ с правами `0600`. Каталог — `-home`, иначе `WIRECUT_HOME`, иначе `~/.wirecut`. stdout пустой. В stderr путь к `ca.pem` и строка про `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` и `SSL_CERT_FILE`: клиент сам указывает этот PEM. В системное хранилище CA не ставится.

`path` печатает путь к `ca.pem` в stdout и больше ничего.

`proxy -tls=mitm` создаёт те же `ca.pem` и `ca.key`, если их ещё нет. По умолчанию `-tls=off`.

## Архитектура

Один процесс биндит один адрес и говорит на одном протоколе. `cmd/wirecut` обрабатывает SIGINT и SIGTERM. `internal/cli` разбирает флаги и запускает сервер выбранного протокола.

`internal/rules` читает YAML `version: 1` и выбирает первое совпавшее правило. Насос протокола выполняет это решение. Delay спит, пока сообщение стоит в голове очереди своего направления, поэтому более позднее сообщение того же направления ждёт за ним. Решение — forward, drop, rewrite, duplicate или close. У gRPC завершающее действие — трейлеры `grpc_status`. Правило может ещё inject одного сообщения. WebSocket ping и pong в эту очередь не входят. MQTT PINGREQ и подтверждения QoS пишутся, не дожидаясь задержанного PUBLISH.

`internal/ws` ретранслирует WebSocket по HTTP/1.1. С пустым `-upstream` клиент принимается, а несовпавшее клиентское сообщение отбрасывается. Ответить в этом режиме могут inject и close. `internal/grpcproxy` проксирует один RPC по HTTP/2: открытый текст h2c или ALPN `h2`, когда задан `-tls`. Индекс получает length-prefixed сообщение. `internal/mqtt` открывает второе соединение на `-upstream` и пишет неизменённый пакет исходными байтами. `-protocol mqtt` — этот splice по TCP, для MQTT 3.1.1 и MQTT 5. `-protocol mqtt-ws` — тот же кодек поверх WebSocket: одно бинарное сообщение, один управляющий пакет. QoS 2 уходит исходными байтами. `close` шлёт DISCONNECT сначала брокеру, затем клиенту. На MQTT 5 в этом DISCONNECT есть reason code.

`internal/proxy` учитывает байты сообщений, слоты очереди и кольцо инспектора. `wirecut tui` читает это кольцо. Ретрансляция пишет в кольцо и идёт дальше. `internal/proto` компилирует `-proto` и `-descriptor-set` на старте для `-print=messages` и для `rewrite.set`. Пересылка идёт и без загруженной схемы. `internal/tlsx` хранит MITM CA в `ca.pem` и `ca.key` (права `0600`). Лист живёт 24 часа. Имя листа берётся из SNI или из `-advertise-name`, если клиент SNI не прислал.

Стабильная поверхность — CLI. Тесты импортируют `internal/`.

## Коды выхода

| Код | Когда |
| --- | --- |
| 0 | SIGINT или SIGTERM обработан, остановка уложилась в `-grace`, каждый `-expect` сошёлся, и при `-strict` (по умолчанию включён) счётчики oversize и skipped_qos2 нулевые |
| 1 | `-expect` не сошёлся, strict-счётчик ненулевой, повторный сигнал принудительно завершил процесс, или перехвачена паника |
| 2 | флаги, YAML, cleartext не на loopback, ошибка TLS, MQTT без `-upstream`, или `tui` без терминала |
| 3 | `bind` не удался |

## Участие

[CONTRIBUTING.md](CONTRIBUTING.md)

## Лицензия

Apache-2.0. Текст в [LICENSE](LICENSE).
