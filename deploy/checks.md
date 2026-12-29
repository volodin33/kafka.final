# Ручной запуск и проверки

Откройте Bash в `deploy`. Подготовьте локальные пароли и сертификаты один раз. Не добавляйте `.env` и `.secrets/` в Git.

```bash
export MSYS_NO_PATHCONV=1
bash scripts/prepare-secrets.sh
```

Для ручного запуска и интеграционных тестов нужны свободные порты `19094–19096` и `19194` для Kafka. PostgreSQL использует `15432`. Запускайте сценарии по очереди, каждый в своём проекте.

## Очистка демостенда

Для обычной остановки достаточно `bash demo.sh down`. Команда ниже удаляет контейнеры и тома демостенда этой копии проекта без возможности восстановления. Выполняйте её из корня проекта до переноса или удаления каталога.

```bash
bash demo.sh down --volumes
```

## Ручной запуск

```bash
export COMPOSE_PROJECT_NAME="fsp-final-manual-$(date +%s)"
docker compose config --quiet
docker compose up -d
docker wait $(docker compose ps -aq kafka-main-init kafka-secondary-init postgres-init hdfs-init)
docker compose ps -a
```

Дождитесь четырёх кодов `0` и статуса `healthy` у брокеров, PostgreSQL, NameNode и DataNode. Задайте запрет до первой публикации.

```bash
docker compose build cli filter-worker storage-worker
docker compose run --rm --no-deps cli ban add product-007
docker compose up -d --no-deps filter-worker storage-worker
docker compose logs --tail=40 filter-worker
```

Когда появится `Filter stream state RUNNING`, отправьте товары.

```bash
docker compose run --rm --no-deps cli shop publish
docker compose logs --tail=40 storage-worker
```

После записи шести товаров запросите велосипед Елены. Поиск должен вернуть `product-001`.

```bash
docker compose run --rm --no-deps cli client search Елена 'Shulz Boys'
```

После репликации [запустите Spark](#расчёт-в-spark) в том же проекте. Когда StorageWorker сохранит результат, запросите рекомендации.

```bash
docker compose run --rm --no-deps cli client recommendations Елена
docker compose run --rm --no-deps cli ban list
```

Команда `ban remove product-007` снимает запрет. Изменения действуют на новые сообщения после применения ревизии фильтром. Старые товары остаются в БД. [Настройки приложений](../src/appsettings.json) можно переопределить через переменные окружения.

```bash
docker compose --profile applications down
unset COMPOSE_PROJECT_NAME
```

## Расчёт в Spark

При ручном запуске соберите приложение из каталога `analytics/Marketplace.Analytics` командой `mvn -B verify` с JDK 11. В Git Bash без локального Maven используйте Docker.

```bash
export MSYS_NO_PATHCONV=1
docker run --rm \
  -v "$(cygpath -m "$PWD"):/work" -w /work \
  maven:3.9.9-eclipse-temurin-11@sha256:8d3b35643e52d707b16a3e9b52698be1b75c2b45beb5d0e37d35e881f0a18ced \
  mvn -B verify
```

Вернитесь в `deploy` в том же терминале, где задали `COMPOSE_PROJECT_NAME`. Дождитесь репликации товаров и события поиска во второй кластер.

```bash
docker compose --profile analytics run --rm spark-batch --batch-id run-001
```

Spark сохранит оба потока в HDFS в `/fsp-final/input/parquet/batch_id=run-001/`. Повтор с тем же ID перезапишет этот снимок. Для нового снимка смените ID.

Проверьте [ответ CLIENT](#ручной-запуск). Для Елены ожидается `["product-005","product-002"]`. Если последний поиск ничего не нашёл, список будет пустым.

## Мониторинг Kafka

Выполните из `deploy` на отдельном стенде с подготовленными секретами. Проверка временно остановит `kafka-main-3`, затем перезапустит Prometheus, Grafana и Alertmanager.

```bash
export MSYS_NO_PATHCONV=1
export COMPOSE_PROJECT_NAME="fsp-final-monitoring-$(date +%s)"
docker compose -f compose.yaml -f compose.monitoring.yaml --profile monitoring config --quiet
docker compose -f compose.yaml -f compose.monitoring.yaml --profile monitoring build kafka-main-1
docker compose -f compose.yaml -f compose.monitoring.yaml --profile monitoring up -d prometheus grafana alertmanager kafka-main-1 kafka-main-2 kafka-main-3 kafka-secondary
bash scripts/verify-monitoring.sh
```

[Grafana](http://127.0.0.1:13000) показывает доступность четырёх брокеров, трафик и состояние реплик. [Prometheus](http://127.0.0.1:19090) опрашивает [JMX Exporter](monitoring/jmx-exporter/kafka.yml) каждые 15 секунд. Для графиков скорости нужны минимум два опроса.

При отказе брокера в [Alertmanager](http://127.0.0.1:19093) должен появиться алерт `KafkaBrokerDown`. После восстановления он должен исчезнуть. Скрипт проверяет оба перехода и выводит `PASS monitoring scenario`.

Остановите тестовый стенд в том же терминале.

```bash
docker compose -f compose.yaml -f compose.monitoring.yaml --profile monitoring down
unset COMPOSE_PROJECT_NAME
```

## Проверка Kafka

Сценарий перезапускает MirrorMaker 2 и останавливает один брокер. Используйте отдельный проект без других источников данных. Без имени проекта скрипт обращается к `fsp-final`.

```bash
export COMPOSE_PROJECT_NAME="fsp-final-kafka-$(date +%s)"
docker compose up -d mirror-maker-2
docker wait $(docker compose ps -aq kafka-main-init kafka-secondary-init)
docker compose logs --tail=50 mirror-maker-2
# После двух кодов 0 и запуска MirrorSourceConnector
COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:?}" bash scripts/verify-kafka.sh
docker compose --profile tools down
unset COMPOSE_PROJECT_NAME
```

Ожидайте `PASS` для TLS и ACL, доставки в оба удалённых топика до и после перезапуска и чтения записи после восстановления брокера. Настройки топиков и права заданы в [main](scripts/init-kafka-main.sh) и [secondary](scripts/init-kafka-secondary.sh).

## Проверки .NET на отдельном стенде

Нужен .NET SDK 10. Оставьте настройки БД из `deploy/.env.example` и перейдите в корень проекта.

```bash
dotnet build Marketplace.slnx
dotnet test Marketplace.slnx --no-build
project="fsp-final-5-$(date +%s)"
fsp_compose() { docker compose -p "$project" -f deploy/compose.yaml "$@"; }
fsp_compose up -d mirror-maker-2 postgres-init
docker wait $(fsp_compose ps -aq kafka-main-init kafka-secondary-init postgres-init)
# После трёх кодов 0
fsp_compose build cli filter-worker storage-worker
fsp_compose up -d --no-deps filter-worker storage-worker
fsp_compose logs --tail=40 filter-worker mirror-maker-2
# После RUNNING у фильтра и запуска MirrorSourceConnector
FSP_FILTER_PROJECT="$project" dotnet test Marketplace.slnx --no-build
bash tests/verify-recovery.sh "$project"
fsp_compose --profile applications down
```

Без стенда проходят 27 тестов, два пропускаются. Со стендом проходят все 29. Тесты подают контрольные рекомендации от роли `spark`. Скрипт восстановления останавливает PostgreSQL и проверяет, что смещение подтверждается только после записи в БД. В конце ожидается `PASS`.

## Проверки без Docker

Запустите эти команды из корня проекта.

```bash
bash tests/verify-kafka-secrets.sh
bash tests/verify-kafka-topics.sh
bash tests/verify-analytics-records.sh
python -B tests/verify-monitoring-api.py
```
