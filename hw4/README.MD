# HW4

## Запуск

```bash
docker compose up -d
docker compose ps -a
```

Ждём Exited (0) у hdfs-init, clickhouse-init и redis-load

## Эксперименты

```bash
docker compose run --rm --no-deps hdfs-init
./scripts/hdfs-failure.sh
docker compose run --rm --no-deps clickhouse-init
docker compose run --rm --no-deps redis-load
./scripts/verify.sh
```

Проверяем файл через fsck: файл 210 MiB занял 7 блоков при размере блока 32 MiB, у каждого три реплики на разных DataNode

![HDFS: блоки и реплики](screenshots/hdfs-1.png)

Сравниваем map reduce без combiner и с ним: map output одниаковый, Reduce input сократился с 4232939 до 35, суммы совпали, 423 битые строки пропущены и посчитаны

![HDFS: сравнение combiner](screenshots/hdfs-2.png)

Останавливаем DataNode и возвращаем его обратно - ожидаем, что двух оставшихся реплик хватит для чтения и MapReduce; видим успешное выполнение и изменение under-replicated blocks 0 -> 7 -> 0

![HDFS: отказ и восстановление](screenshots/hdfs-3.png)

Считаем события по типам и часам: видим 10 млн строк за три месяца; месячные партиции разделяют данные, ключ (event_type, event_time, user_id) групирует типы и время

![ClickHouse: события по часам](screenshots/clickhouse-1.png)

Считаем сумму purchase по пользователям и выводим десять наибольших значений

![ClickHouse: топ пользователей](screenshots/clickhouse-2.png)

Считаем квантили amount по странам: медиана нулевая из-за view и click, у которых amount равен нулю

![ClickHouse: квантили](screenshots/clickhouse-3.png)

Запускаем 10000 запросов в один поток с лимитом 20 за 60 секунд на пользователя: 2000 разрешений, 8000 отказов, ошибок нет, AOF включён, noeviction сохраняет счётчики, чтобы вытеснение не позволяло обходить лимит

![Redis: один поток](screenshots/redis-1.png)

Повторяем нагрузку в 8 потоков: смотрим скорость и задержки, результат ограничения остаётся тем же

![Redis: восемь потоков](screenshots/redis-2.png)

Повторяем в 32 потока: лимит сохраняется, после истечения ttl запрос снва разрешается

![Redis: тридцать два потока](screenshots/redis-3.png)
