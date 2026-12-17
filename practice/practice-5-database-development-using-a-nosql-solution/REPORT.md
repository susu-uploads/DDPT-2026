# Практическая работа № 5. Разработка базы данных с использованием NoSQL-решения

Бабушкин Михаил Вадимович, ЕТ-228. Технологии распределенной обработки данных.

## Что сделано

В Ubuntu установил Apache HBase 2.6.0 в псевдораспределённом режиме. Создал таблицу `Writers`, добавил трёх писателей, выполнил выборки и удалил таблицу. Для задания со звёздочкой загрузил в `Retail` миллион транзакций из CSV в HDFS. Написал приложение на PySpark, которое читает данные из HBase через HappyBase и Thrift.

| Запрос | Результат |
|---|---:|
| Стоимость покупки меньше 10 у.е. | 52 874 транзакции |
| Сумма покупок по кредитным картам | 13 123 764,94 у.е. |
| Покупатель с наибольшим числом транзакций | Michael Smith, 454 |
| Самый частый товар | Toothpaste, 73 324 |

## Как сдавать

### Что прикрепить

В [задание Moodle](https://edu.susu.ru/mod/assign/view.php?id=8720675) загрузить **PDF и шесть отдельных файлов**.

- [БабушкинМВ-ЕТ228.pdf](БабушкинМВ-ЕТ228.pdf) — на страницах 2–5 показаны запуск HBase и операции с `Writers`. На страницах 6–10 видны загрузка транзакций, результаты четырёх запросов и веб-интерфейсы. На страницах 11–13 приведены схема и код.
- [writers.hbase](writers.hbase) — создание, заполнение, выборки и удаление `Writers`.
- [schema.hbase](schema.hbase) — структура таблицы `Retail` и команда её создания.
- [load.py](load.py) — загрузка транзакций из HDFS в HBase.
- [retail.py](retail.py) — четыре запроса Spark к HBase.
- [run.sh](run.sh) — запуск приложений через `spark-submit`.
- [requirements.txt](requirements.txt) — версия HappyBase для установки.

По [условию](TASK.md) на 5 баллов нужно показать работу HBase и Spark на компьютере и ответить на три вопроса.

### Перед защитой

**Быстрый старт.** В Firefox внутри Ubuntu открыть `file:///home/mikhail/Developer/practice-5/REPORT.html`. На этой странице есть ссылки на все пять работ.

Открыть [HBase Master](http://localhost:16010/), [Spark Master](http://localhost:8080/) и [HDFS](http://localhost:9870/explorer.html#/practice-5/under-10). В отдельную вкладку через `Ctrl+L` вставить `file:///home/mikhail/Developer/practice-5/`.

Это **папка работы**. В ней сохранён вывод команд и программы. Для показа открыть **writers-result.txt** (1), **row-result.txt** (2), **retail-result.txt** (3). Назад — `Alt+←`.

![Вывод команд Writers, одна строка Retail и четыре результата Spark](web-files.png)

<details>
<summary>Терминал · проверить службы и запустить недостающие</summary>

Открыть `Ctrl+Alt+T`. Все команды выполнять в одном терминале.

```bash
cd ~/Developer/practice-5
jps
```

| Служба | Процессы |
|---|---|
| HDFS и YARN | `NameNode`, `DataNode`, `SecondaryNameNode`, `ResourceManager`, `NodeManager` |
| HBase и ZooKeeper | `HMaster`, `HRegionServer`, `HQuorumPeer` |
| Доступ Python к HBase | `ThriftServer` |
| Spark Standalone | `Master`, `Worker` |

Если всё работает, перейти к шагу 1. После перезагрузки запускать только отсутствующие службы по порядку.

```bash
start-dfs.sh
start-yarn.sh
hdfs dfsadmin -safemode wait
start-hbase.sh
hbase-daemon.sh start thrift -b 127.0.0.1
start-master.sh
start-worker.sh spark://localhost:7077
jps
```

Если Spark не может подключиться к порту 9090, проверить `ThriftServer` и `tail -n 20 retail.log`.

</details>

### 1. Проверить HBase

**Что показать.** Один действующий RegionServer и пользовательская таблица `Retail`.

**Firefox.** Открыть [HBase Master](http://localhost:16010/). В **Region Servers → Base Stats** показать состояние **Normal**. Прокрутить до **Tables → User Tables** и найти **Retail**.

![Активный RegionServer в состоянии Normal](web-server.png)

<details>
<summary>Терминал · версия, каталог HBase и таблицы</summary>

```bash
hbase version | head -n 1
hdfs dfs -ls /hbase
printf "%s\n" "status 'simple'" "list" | hbase shell -n
```

Ожидаются `2.6.0-hadoop3`, каталог HBase в HDFS, один работающий сервер и `Retail`.

</details>

**Что сказать.** «HMaster управляет регионами. RegionServer обслуживает чтение и запись. Файлы HBase хранятся в HDFS».

### 2. Создать Writers и показать три семейства

**Что показать.** У `Writers` три семейства столбцов — `author`, `books` и `children`.

**Firefox.** В папке работы открыть **writers-result.txt**. В начале видны **create**, **list**, **describe**, затем восемь команд **put**. После полного прохождения задания таблица удалена, поэтому обычно её уже нет на главной странице HBase.

![Создание Writers, список таблиц и описание семейств](web-create.png)

<details>
<summary>Firefox · открыть живую таблицу между созданием и удалением</summary>

Выполнить блок создания ниже. Обновить [HBase Master](http://localhost:16010/) и нажать **Tables → User Tables → Writers** (1). **Retail** (2) понадобится в шаге 5.

![Обе таблицы видны, пока Writers существует](web-tables.png)

На странице [Writers](http://localhost:16010/table.jsp?name=Writers) прокрутить до **Table Schema** и показать три названия в первой строке.

![В схеме Writers видны author, books и children](web-writers.png)

</details>

<details>
<summary>Терминал · создать и заполнить Writers, оставив её для показа</summary>

```bash
cd ~/Developer/practice-5
cat writers.hbase
echo "exists 'Writers'" | hbase shell -n
```

Только при `false` создать таблицу. Если она уже существует, проверить её содержимое и пропустить создание.

```bash
{
  head -n 1 writers.hbase
  echo list
  echo "describe 'Writers'"
  sed '1d;/^scan /,$d' writers.hbase
} | hbase shell -n
```

Появятся `Created table Writers`, описание схемы и восемь записанных ячеек. Для живого показа продолжать по шагам 3 и 4.

</details>

**Что сказать.** «Ключ строки — номер писателя. У разных писателей могут быть заполнены разные столбцы».

### 3. Прочитать строки и применить два фильтра

**Что показать.** В Firefox открыть **writers-result.txt**. Через `Ctrl+F` найти `scan 'Writers'`. Далее листать вниз.

| Команда | Что видно в Firefox |
|---|---|
| `scan` | Три строки. Только у Некрасова заполнено `children:num = 0`. |
| `get` по ключу `1` | Pushkin A.S., возраст 221, книга Fairy tales. |
| `get` по ключу `1` с `books:book` | Только Fairy tales. |
| Фильтр `author:name` | Одна строка с именем Pushkin A.S. |
| Фильтр `author:age >= 50` | Только ключ `1`. У двух других возраст отсутствует. |

![Просмотр таблицы, одной строки и одной ячейки](web-get.png)

<details>
<summary>Терминал · выполнить выборки на таблице из шага 2</summary>

```bash
cd ~/Developer/practice-5
grep -E '^(scan|get) ' writers.hbase | hbase shell -n
```

Сначала видны `3 row(s)`. Каждая из следующих четырёх выборок даёт `1 row(s)`. Для ввода вручную запустить `hbase shell` и вставлять строки `scan` и `get` из [writers.hbase](writers.hbase). Для выхода ввести `exit`.

</details>

**Что сказать.** «Возраст хранится строкой. Чтобы сравнить его с трёхзначным `221`, порог записал как `050`. Строки без возраста исключил».

### 4. Удалить Writers и подтвердить результат

**Что показать.** Обе отфильтрованные выборки вернули Пушкина. После `disable` и `drop` проверка `exists` вернула `false`.

**Firefox.** В **writers-result.txt** нажать `Ctrl+End`. Показать фильтры и строку **Table Writers does not exist**. В [HBase Master](http://localhost:16010/) обновить **Tables → User Tables**. После удаления осталась **Retail**.

![Два фильтра, отключение, удаление и итоговая проверка](web-filter.png)

<details>
<summary>Терминал · завершить показ только для учебной Writers, созданной в шаге 2</summary>

Если таблица уже удалена, достаточно последней команды. Для завершения живого показа выполнить весь блок.

```bash
cd ~/Developer/practice-5
sed -n '/^disable /,$p' writers.hbase | hbase shell -n
printf "%s\n" "exists 'Writers'" "list" | hbase shell -n
```

Ожидаются `false` и `Retail`. Если нужен весь цикл без остановки на схеме, при отсутствии `Writers` можно вместо шагов 2–4 запустить `hbase shell -n < writers.hbase | tee writers.log`. Скрипт сам удалит созданную им таблицу.

</details>

**Что сказать.** «Сначала отключил учебную таблицу, потом удалил и проверил, что её больше нет».

### 5. ★ Структура Retail и пример покупки

**Что показать.** Ключ — `Transaction_ID`, семейство — `tx`, регионов — четыре.

**Firefox.** На [главной HBase](http://localhost:16010/) выбрать **Tables → User Tables → Retail**. В [Table Schema](http://localhost:16010/table.jsp?name=Retail) показать **tx** и **VERSIONS = 1**.

![Семейство tx и число версий в схеме Retail](web-retail.png)

Прокрутить ниже **Table Regions** до **Regions by Region Server**. В столбце **Region Count** видно **4**.

![Регионов четыре, обслуживает их один сервер](web-regions.png)

В папке работы открыть **row-result.txt**. Нажать `Ctrl+F` и найти `Stacey Price`. У чека `1000000000` сумма `71.65` и способ оплаты `Mobile Payment`.

<details>
<summary>Терминал · посмотреть схему, регионы и одну строку</summary>

```bash
cd ~/Developer/practice-5
cat schema.hbase
echo "list_regions 'Retail'" | hbase shell -n
printf "%s\n" "describe 'Retail'" "get 'Retail', '1000000000'" | hbase shell -n | tee row-result.txt
```

Ожидаются четыре диапазона ключей и 12 столбцов семейства `tx` в первой транзакции.

</details>

<details>
<summary>Терминал · только если попросят показать повторную загрузку</summary>

Таблица уже заполнена. Повторный запуск перезапишет значения по тем же ключам.

```bash
cd ~/Developer/practice-5
hdfs dfs -ls /data/Retail_Transactions_Dataset.csv
hbase shell -n < schema.hbase
bash run.sh load.py 2>load.log | tee load.out
echo "count 'Retail', INTERVAL => 250000, CACHE => 1000" | hbase shell -n
```

Spark читает исходный CSV и через HappyBase отправляет пакеты по 500 строк. Итог — `1000000` строк.

</details>

**Что сказать.** «Каждая покупка занимает одну строку. Четыре диапазона ключей позволяют Spark читать таблицу параллельно».

### 6. ★ Четыре запроса Spark

**Что показать.** В папке работы открыть **retail-result.txt**. Показать четыре пронумерованных результата сверху вниз.

| Запрос | Результат |
|---|---|
| 1. Сумма меньше 10 | 52 874 чека. Первая покупка — Victoria Garrett, 5,28. |
| 2. Оплата кредитной картой | 13 123 764,94. |
| 3. Топ-5 покупателей | Лидер — Michael Smith, 454 транзакции. |
| 4. Топ-5 товаров | Лидер — Toothpaste, 73 324 вхождения. |

![Полный вывод Spark с двумя рейтингами и суммой покупок](web-queries.png)

<details>
<summary>Терминал · вывести готовый результат или повторить расчёт</summary>

```bash
cd ~/Developer/practice-5
cat retail-result.txt
```

Для нового запуска выполнить следующий блок. Программа обновит выгрузку `/practice-5/under-10`. Затем нажать `Ctrl+R` в Firefox.

```bash
bash run.sh retail.py 2>retail.log | tee retail-result.txt
```

`run.sh` вызывает `spark-submit` с Python из `.venv`. В начале вывода ожидается `1000000` транзакций. Далее идут четыре результата из таблицы.

</details>

**Что сказать.** «Покупателей группирую по имени. Для подсчёта товаров `explode` превращает список из каждого чека в отдельные строки».

### 7. ★ Подтвердить выполнение и показать выгрузку

**Что показать.** Задание успешно завершилось. Все 52 874 подходящих чека записаны в HDFS.

**Firefox.** Открыть [Spark Master](http://localhost:8080/). В **Completed Applications** найти **Retail - HBase queries** со статусом **FINISHED**. Если Master перезапускали, повторить запуск из шага 6.

![Задание Retail в списке завершённых приложений](web-spark.png)

В [каталоге under-10](http://localhost:9870/explorer.html#/practice-5/under-10) показать `_SUCCESS`. Нажать **part-…csv → Head the file (first 32K)**. В файле сохранены все 13 полей. Имя CSV меняется после каждого запуска.

![Маркер успешной записи и файл с полной выборкой](web-hdfs.png)

<details>
<summary>Терминал · проверить Spark и посчитать строки в HDFS</summary>

```bash
python3 - <<'PY'
import json
from urllib.request import urlopen
s = json.load(urlopen('http://localhost:8080/json/'))
for app in s['completedapps']:
    if app['name'] == 'Retail - HBase queries':
        print(app['name'], app['state'])
PY
hdfs dfs -ls -C /practice-5/under-10
hdfs dfs -cat '/practice-5/under-10/part-*.csv' | tail -n +2 | wc -l
hdfs dfs -cat '/practice-5/under-10/part-*.csv' | sed -n '1,4p'
```

Ожидаются `FINISHED`, два файла и `52874` строки без заголовка.

</details>

**Что сказать.** «В окне программы показаны первые пять чеков. В HDFS записана вся выборка».

## Контрольные вопросы

### Что такое семейство столбцов в HBase? Как создать семейство столбцов?

Семейство объединяет столбцы, которые HBase хранит вместе. На уровне семейства задаются, например, число версий ячейки и сжатие. В имени `author:name` часть `author` обозначает семейство, а `name` — конкретный столбец внутри него. Семейства задаю при создании таблицы командой `create 'Writers', 'author', 'books', 'children'`. В существующую таблицу семейство можно добавить через `alter`. Новый столбец внутри семейства появляется при записи через `put`.

### Какие операции над данными есть в языке запросов HBase?

`put` записывает или обновляет значение, `get` читает строку или отдельную ячейку по ключу, `scan` перебирает строки и поддерживает фильтры. `count` считает строки, `delete` помечает значение для удаления, `deleteall` удаляет все версии указанных данных. Для счётчиков есть `incr`. Команды `create`, `describe`, `alter`, `disable` и `drop` управляют самой таблицей.

### Зачем нужен процесс HMaster? Назовите его основные функции.

HMaster управляет кластером HBase. Он назначает регионы серверам RegionServer, распределяет нагрузку, следит за доступностью серверов и переназначает регионы при сбоях. Также он обрабатывает создание, изменение и удаление таблиц. Чтение и запись строк обслуживает RegionServer. В этой работе один RegionServer обслуживает все четыре региона `Retail`.
