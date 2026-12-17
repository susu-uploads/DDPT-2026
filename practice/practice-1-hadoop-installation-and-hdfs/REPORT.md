# Практическая работа № 1. Установка платформы Hadoop. Работа с HDFS

Бабушкин Михаил Вадимович, ЕТ-228. Технологии распределенной обработки данных.

## Что сделано

В виртуальной машине `DDPT-2026` установил OpenJDK 8, настроил SSH и запустил Apache Hadoop 3.2.4. В Ubuntu 24.04.5 LTS на ARM64 все службы работают на одном узле в отдельных Java-процессах. Проверил HDFS и YARN. Тестовое задание MapReduce завершилось со статусом `SUCCEEDED`.

В HDFS создал каталог `/data` и загрузил два файла. Для задания со звёздочкой использовал [Retail Transactions Dataset с Kaggle](https://www.kaggle.com/datasets/prasad22/retail-transactions-dataset). Контрольные суммы SHA-256 исходного CSV и его копии в HDFS совпали.

Локальные файлы в Ubuntu лежат в `~/Developer/practice-1`. В этой папке находятся `data.txt`, архив `Retail.zip`, исходный `Retail_Transactions_Dataset.csv` и памятка `DDPT-1.txt`. В HDFS обе работы используют общий каталог `/data`.

| Файл в HDFS | Размер файла | Размер блока | Блоков | Фактор репликации |
|---|---:|---:|---:|---:|
| `/data/data.txt` | 34 байта | 128 МиБ | 1 | 1 |
| `/data/Retail_Transactions_Dataset.csv` | 169 434 567 байт | 64 МиБ | 3 | 1 |

## Как сдавать

### Что прикрепить

В [задание Moodle](https://edu.susu.ru/mod/assign/view.php?id=8720671) загрузить **только [БабушкинМВ-ЕТ228.pdf](БабушкинМВ-ЕТ228.pdf)**.

На странице 2 показаны запуск HDFS и YARN, создание и чтение `data.txt`. На странице 3 видны загрузка CSV с блоками по 64 МиБ, расположение трёх блоков на диске и подсчёт транзакций. На странице 4 — веб-интерфейсы YARN и HDFS.

Для скриншотов я повторил загрузку в отдельный каталог `/practice-1/demo-…`. На защите показываю исходные файлы в `/data`. Номера блоков у копий отличаются. Команды для повторной загрузки приведены в конце инструкции.

По [условию](TASK.md) на 5 баллов нужно показать все три пункта и ответить на вопросы.

### Перед защитой

**Быстрый старт.** В Firefox внутри Ubuntu открыть `file:///home/mikhail/Developer/practice-1/REPORT.html`. На этой странице есть ссылки на все пять работ.

Адреса вставлять через `Ctrl+L`. Команды раскрываются под снимками. Для проверки служб открыть терминал через `Ctrl+Alt+T`.

```bash
cd ~/Developer/practice-1
jps
```

Для задания нужны пять процессов из шага 1. Если они уже есть, переходить к показу.

<details>
<summary>Если службы выключены</summary>

Запускать только отсутствующие группы. Сначала HDFS, затем YARN.

```bash
start-dfs.sh
start-yarn.sh
hdfs dfsadmin -safemode wait
jps
```

**Не форматировать NameNode повторно.** Это лишит доступа к данным в HDFS.

</details>

### 1. Работающие службы Hadoop

**Что показать.** На одном узле работают и HDFS, и YARN.

**Firefox.** Открыть [HDFS](http://localhost:9870/). В **Overview** прокрутить до **Live Nodes**. Нажать на эту ссылку и показать `DDPT-2026` в **Datanodes**.

![HDFS, строка Live Nodes показывает один доступный узел](web-live.png)

Открыть [YARN](http://localhost:8088/cluster/nodes). Слева выбрать **Nodes**. Показать **Active Nodes = 1**, **Unhealthy Nodes = 0** и **RUNNING**.

![YARN, раздел Nodes, активные узлы и состояние RUNNING](web-yarn.png)

Для просмотра сохранённого вывода открыть `file:///home/mikhail/Developer/practice-1/services.txt`.

**Обязательно в терминале.** В выводе `jps` показать `NameNode`, `DataNode`, `SecondaryNameNode`, `ResourceManager` и `NodeManager`. Номера процессов меняются.

<details>
<summary>Терминал · проверить версии, SSH, HDFS и YARN</summary>

```bash
java -version
hadoop version | head -n 1
ssh localhost hostname
jps
hdfs dfsadmin -report | grep 'Live datanodes'
yarn node -list
```

Ожидаются Java 8, Hadoop 3.2.4, имя `DDPT-2026`, один DataNode и один узел `RUNNING`. SSH работает по ключу внутри Ubuntu.

</details>

**Что сказать.** «Все пять служб работают на одной виртуалке. HDFS хранит файлы, YARN распределяет ресурсы».

### 2. Сравнить data.txt в Ubuntu и HDFS

**Что показать.** Одинаковые три строки в двух копиях. В HDFS файл занимает один блок.

**Firefox.** Открыть `file:///home/mikhail/Developer/practice-1/data.txt`. Во второй вкладке открыть [HDFS](http://localhost:9870/), выбрать **Utilities → Browse the file system → data**.

![Меню Utilities и пункт Browse the file system](web-browse.png)

В [каталоге /data](http://localhost:9870/explorer.html#/data) нажать имя **data.txt** (1). CSV (2) понадобится на следующем шаге.

![Файл data.txt и параметры CSV в каталоге data](web-data.png)

Нажать **Head the file (first 32K)**. В **File contents** видны три строки. Раскрыть **Block information**. В списке только **Block 0**, размер 34 байта. Нажать **Close**.

![Просмотр текста и единственного блока data.txt](web-text.png)

<details>
<summary>Терминал · сравнить файлы и проверить блок</summary>

```bash
cat data.txt
hdfs dfs -ls /data
hdfs dfs -cat /data/data.txt
hdfs fsck /data/data.txt -files -blocks | grep -E 'bytes,|Live_repl|^Status'
```

Обе команды чтения выводят `Hadoop HDFS`, `Hadoop YARN`, `MapReduce`. В проверке видны `34 bytes`, `1 block(s)` и `HEALTHY`.

</details>

**Что сказать.** «Локальный файл скопирован в HDFS. Все 34 байта поместились в один блок».

### 3. ★ Размер блоков CSV, репликация и последние строки

**Что показать.** У файла три блока, у каждого одна копия.

**Firefox.** В [/data](http://localhost:9870/explorer.html#/data) показать **Block Size = 64 MB** и **Replication = 1**. Нажать **Retail_Transactions_Dataset.csv**.

1. В **Block information** переключить **Block 0**, **Block 1**, **Block 2**. Сравнить **Block ID** и **Size**.
2. Нажать **Tail the file (last 32K)**. Прокрутить **File contents** до конца. Последний чек — `1000999999`.

![Последний блок CSV и просмотр конца файла](web-csv.png)

<details>
<summary>Терминал · размер, копии, блоки и последние три строки</summary>

```bash
csv=/data/Retail_Transactions_Dataset.csv
hdfs dfs -stat 'Bytes=%b  Block size=%o  Replicas=%r' "$csv"
hdfs fsck "$csv" -files -blocks | grep -E 'bytes,|Live_repl|^Status'
hdfs dfs -tail "$csv" | tail -n 3
```

Размер файла — `169434567` байт. Первые два блока по `67108864` байта, третий — `35216839`. У каждого `Live_repl=1`.

</details>

**Что сказать.** «Два блока по 64 МиБ заполнены целиком. Оставшиеся 33,6 МиБ заняли третий блок».

### 4. ★ Найти блоки на диске Ubuntu

**Что показать.** Имена файлов на диске совпадают с **Block ID** из HDFS.

**Firefox.** Вставить `file:///home/mikhail/dfs/data/current/`. Открыть **BP-… → current → finalized → subdir0 → subdir0**. Нажать `Ctrl+F` и найти `blk_1073741843`. Показать три файла с окончаниями `1843`, `1844` и `1845` без `.meta`.

![Три блока исходного CSV в каталоге DataNode](web-disk.png)

<details>
<summary>Терминал · найти файлы по актуальным идентификаторам</summary>

```bash
hdfs getconf -confKey dfs.datanode.data.dir
hdfs fsck /data/Retail_Transactions_Dataset.csv -files -blocks |
  grep -oE 'blk_[0-9]+' | while read -r block; do
    find ~/dfs/data -type f -name "$block" -printf '%p  %s bytes\n'
  done
```

Ожидаются три файла под `/home/mikhail/dfs/data`. Если CSV загрузили заново, взять новые номера и пути из вывода.

</details>

**Что сказать.** «DataNode хранит каждый блок отдельным файлом. Рядом в `.meta` лежат контрольные суммы».

### 5. ★ Посчитать транзакции

**Что показать.** С заголовком 1 000 001 строка, без него 1 000 000 покупок.

**Firefox.** В `file:///home/mikhail/Developer/practice-1/` открыть **rows.txt**. В конце файла видны результаты предыдущего подсчёта.

![Заголовок, последние покупки и два счётчика](web-rows.png)

**Терминал.** По заданию нужно показать команду подсчёта. Веб-интерфейс HDFS выводит только фрагмент файла.

```bash
csv=/data/Retail_Transactions_Dataset.csv
hdfs dfs -cat "$csv" | wc -l
hdfs dfs -cat "$csv" | tail -n +2 | wc -l
```

**Что сказать.** «`wc -l` считает строки, а `tail -n +2` пропускает заголовок».

<details>
<summary>Если попросят заново создать и загрузить файлы</summary>

**Терминал.** Для загрузки с размером блока 64 МиБ нужен параметр `-D dfs.blocksize`. Использовать отдельную папку, чтобы сохранить общий каталог `/data`.

```bash
cd ~/Developer/practice-1
demo=$(mktemp -d demo-XXXXXXXX)
target="/practice-1/$demo"
printf '%s\n' 'Hadoop HDFS' 'Hadoop YARN' 'MapReduce' > "$demo/data.txt"
hdfs dfs -mkdir -p "$target"
hdfs dfs -put "$demo/data.txt" "$target/"
hdfs dfs -D dfs.blocksize=67108864 -put Retail_Transactions_Dataset.csv "$target/"
hdfs dfs -ls "$target"
hdfs fsck "$target/Retail_Transactions_Dataset.csv" -files -blocks
```

После загрузки открыть [папку повторных загрузок](http://localhost:9870/explorer.html#/practice-1) и выбрать новый `demo-…`. Ожидаются оба файла и три блока CSV с новыми номерами.

</details>

## Контрольные вопросы

### Что такое фактор репликации и как его изменить?

Это заданное число копий каждого блока на разных DataNode. Команда `hdfs dfs -setrep 2 /data/data.txt` задаёт две копии. В этой работе один DataNode, поэтому вторую копию разместить негде. Для показа оставить фактор 1. Изменение на 2 по условию необязательно.

### Как определить количество блоков файла?

Разделить размер файла на размер блока и округлить вверх. Для CSV это `169434567 / 67108864 ≈ 2,52`, то есть 3 блока. Фактическое число показывает `hdfs fsck /data/Retail_Transactions_Dataset.csv -files -blocks`. Фактор репликации влияет на число копий каждого блока.

### Какими командами можно отобразить файл из HDFS?

`hdfs dfs -cat` выводит файл целиком, `-text` выводит содержимое в текстовом виде, `-head` показывает начало, `-tail` — конец. Для последних трёх строк этого CSV использовал `hdfs dfs -tail "$csv" | tail -n 3`.
