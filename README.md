# Финальный проект

Магазин отправляет в Kafka [семь велосипедов](data/products.json). Один из них (`product-007`) запрещён к продаже. В каталог попадают шесть. По запросу «Shulz Boys» Елена находит Shulz Boys Don’t Cry и получает две рекомендации из той же категории. CLI и StorageWorker написал на .NET (C#), так как это мой рабочий стек.
Второй кластер с одним брокером так как предполагалось использовать кластер Yandex Cloud, но не успел протестить. В Yandex Cloud могу создать только с одним брокером чтобы не упереться в лимит.

## Запуск

Из корня проекта

```bash
docker build -t fsp-runner - < deploy/runner.Dockerfile
docker run --rm --network host -v /var/run/docker.sock:/var/run/docker.sock \
  -v "$PWD:$PWD" -w "$PWD" fsp-runner bash demo.sh
```

Для остановки добавьте `down` после `demo.sh`. 
- Фильтр на Java (Kafka Streams) сверяет товары со списком запретов. StorageWorker записывает разрешённые товары в PostgreSQL.
- MirrorMaker 2 копирует эти товары и события поиска во второй кластер Kafka.
- Spark сохраняет данные в HDFS. [SQL-запрос](analytics/Marketplace.Analytics/src/main/resources/recommendations.sql) берёт первый товар из последнего поиска и выбирает до трёх других из той же категории, начиная с самых дешёвых. Результат проходит через Kafka и PostgreSQL в клиентский CLI.



