# Практическая работа № 3. Обработка данных с помощью Apache Hive

Бабушкин Михаил Вадимович, ЕТ-228. Технологии распределенной обработки данных.

## Что сделано

В Ubuntu установил Apache Hive 4.0.0 поверх Hadoop 3.2.4. Через Beeline создал в базе `user_posts` таблицы `posts` и `likes` и выполнил восемь запросов. Для задания со звёздочкой подключил к Hive CSV из первой работы. Проверил результат по исходному файлу.

| Показатель | Результат |
|---|---:|
| Транзакций без заголовка | 1 000 000 |
| Транзакций дешевле 10 у.е. | 52 874 |
| Сумма покупок по кредитным картам | 13 123 764,94 у.е. |
| Самый частый покупатель | Michael Smith, 454 транзакции |

## Как сдавать

### Что прикрепить

В [задание Moodle](https://edu.susu.ru/mod/assign/view.php?id=8720673) загрузить **PDF и пять отдельных файлов HiveQL**.

- [БабушкинМВ-ЕТ228.pdf](БабушкинМВ-ЕТ228.pdf) — скриншоты таблиц и результатов запросов. На странице 6 описан импорт CSV.
- [setup.hql](setup.hql) — создание и заполнение таблиц `posts` и `likes`.
- [posts.hql](posts.hql) — восемь запросов по постам и оценкам.
- [import.hql](import.hql) — подключение CSV из HDFS и создание представления `retail`.
- [under-10.hql](under-10.hql) — выборка транзакций дешевле 10 у.е.
- [retail.hql](retail.hql) — подсчёт транзакций, сумма по кредитным картам и ТОП-5 покупателей.

По [условию](TASK.md) на защите нужно показать работу Hive на компьютере и ответить на три вопроса.

### Перед защитой

**Быстрый старт.** В Firefox внутри Ubuntu открыть `file:///home/mikhail/Developer/practice-3/REPORT.html`. На этой странице есть ссылки на все пять работ.

Открыть [HDFS](http://localhost:9870/explorer.html#/usr/hive/warehouse/user_posts.db) и [YARN](http://localhost:8088/cluster/apps). В третью вкладку через `Ctrl+L` вставить `file:///home/mikhail/Developer/practice-3/`.

Здесь три сохранённых вывода Beeline. Открывать их по порядку, возвращаться через `Alt+←`. Для нового расчёта раскрыть команды под нужным шагом и после выполнения нажать `Ctrl+R` в Firefox.

![Выводы по постам, импорту CSV и транзакциям](web-files.png)

<details>
<summary>Терминал · подготовка Hive и Hadoop</summary>

Открыть `Ctrl+Alt+T`. Все команды выполнять из папки работы.

```bash
cd ~/Developer/practice-3
jps
```

Если выключены `NameNode`, `DataNode` и `SecondaryNameNode`, запустить `start-dfs.sh`. Если отсутствуют `ResourceManager` и `NodeManager`, выполнить `start-yarn.sh`.

```bash
hdfs dfsadmin -safemode wait
yarn node -list
hive --version | head -n 1
schematool -dbType derby -info
```

Показать узел `RUNNING`, Hive 4.0.0 и схему Derby 4.0.0. База уже заполнена. Beeline запускать по одному сеансу, дожидаясь завершения каждого.

</details>

### 1. База user_posts и исходные таблицы

**Что показать.** В `posts` четыре поста, в `likes` четыре оценки.

**Firefox.** Открыть [каталог user_posts.db](http://localhost:9870/explorer.html#/usr/hive/warehouse/user_posts.db). Показать **posts** и **likes**. Вернуться в папку работы и открыть **posts-result.txt**. Первые две таблицы — запросы № 1 и 2.

![Каталоги управляемых таблиц posts и likes](web-tables.png)

![Четыре поста и четыре оценки из первых двух запросов](web-posts.png)

<details>
<summary>Терминал · проверить таблицы и выполнить все восемь запросов</summary>

```bash
cd ~/Developer/practice-3
hdfs dfs -ls -C /usr/hive/warehouse/user_posts.db
cat setup.hql posts.hql
beeline -u jdbc:hive2:// -n mikhail --silent=true -f posts.hql 2>posts.log | tee posts-result.txt
```

В начале вывода видны `Funny Story`, `Cool Deal`, `Interesting Post`, `Yet Another Blog` и четыре оценки. Этот запуск даёт результаты шагов 1 и 2.

</details>

**Что сказать.** «Одна строка в `posts` — публикация, в `likes` — оценка пользователя. Таблицы связаны по `p_id`».

### 2. Отбор, соединение и оценки

**Что показать.** В Firefox прокрутить **posts-result.txt** ниже первых двух таблиц. Через `Ctrl+F` найти `num_posts`. В конце файла найти `avg_grade`.

| Запрос | Что видно в Firefox |
|---|---|
| 3. Посты `user1` | Только `Funny Story`. |
| 4. Старше 10 минут | `LIMIT 2` оставил посты № 1 и 2. |
| 5. Количество постов | `num_posts = 4`. |
| 6. `INNER JOIN` | Четыре строки. Пост № 1 встречается дважды, № 3 отсутствует. |
| 7. Число лайков | У № 1 два, у № 2 и 4 по одному. |
| 8. Средняя оценка | По порядку постов — 4,5 · 2,0 · 0,0 · 5,0. |

![В конце файла видны результаты соединения и двух группировок](web-avgs.png)

<details>
<summary>Firefox · где найти результаты запросов № 3–6</summary>

![Пост пользователя, две старые записи, счётчик и соединение](web-mid.png)

</details>

<details>
<summary>Терминал · показать вывод или выполнить отдельный запрос</summary>

```bash
cd ~/Developer/practice-3
cat posts.hql
tail -n +17 posts-result.txt
```

Для повторения всех запросов использовать команду Beeline из шага 1. Для одного запроса запустить клиент.

```bash
beeline -u jdbc:hive2:// -n mikhail --silent=true
```

В приглашении Beeline выполнить запрос № 8.

```sql
USE user_posts;
SHOW TABLES;
SET hive.auto.convert.join=false;
SELECT p.p_id, COALESCE(AVG(l.l_grade), 0.0) AS avg_grade
FROM posts p LEFT JOIN likes l ON p.p_id = l.p_id
GROUP BY p.p_id ORDER BY p.p_id;
```

В строке № 3 ожидается `0.0`. Ввести `!quit` без точки с запятой. Параметр `hive.auto.convert.join=false` отключает проблемную оптимизацию MapJoin в этом сеансе.

</details>

**Что сказать.** «`LEFT JOIN` сохраняет пост без оценок. Для него `AVG` возвращает `NULL`, а `COALESCE` подставляет ноль».

### 3. ★ Подключить CSV как внешнюю таблицу

**Что показать.** В отдельной папке HDFS один CSV. Hive прочитал миллион транзакций.

**Firefox.** В [каталоге retail](http://localhost:9870/explorer.html#/practice-3/retail) нажать **Retail_Transactions_Dataset.csv → Head the file (first 32K)**. В папке работы открыть **import-result.txt**. Оба счётчика равны `1000000`. У Stacey Price три товара и сумма `71.65`.

![Внешняя таблица читает только файл транзакций](web-csv.png)

![Число транзакций, заполненных сумм и пример чека](web-import.png)

<details>
<summary>Терминал · проверить источник и повторить импорт</summary>

```bash
cd ~/Developer/practice-3
hdfs dfs -ls -C /data
hdfs dfs -ls -C /practice-3/retail
cat import.hql
beeline -u jdbc:hive2:// -n mikhail --silent=true -f import.hql 2>import.log | tee import-result.txt
```

В `retail_csv` 13 строковых полей. Представление `retail` исключает заголовок и приводит стоимость к `DECIMAL(12,2)`. Оба счётчика должны совпасть.

</details>

**Что сказать.** «Отдельный каталог исключает `data.txt` из выборки. `OpenCSVSerde` сохраняет список товаров с запятыми в одном поле».

### 4. ★ Три запроса по покупкам

**Что показать.** В папке работы открыть **retail-result.txt**. Сверху вниз показать три результата.

1. **Дешевле 10** — 52 874 транзакции. Пять примеров видны под счётчиком и в **sample.txt**. Все строки лежат в `under-10.tsv`.
2. **Credit Card** — сумма 13 123 764,94.
3. **Топ-5 покупателей** — Michael Smith лидирует с 454 покупками.

![Количество дешёвых покупок, сумма по кредитным картам и пять покупателей](web-results.png)

<details>
<summary>Терминал · выгрузить все покупки дешевле 10 и показать пять примеров</summary>

```bash
cd ~/Developer/practice-3
cat under-10.hql
beeline -u jdbc:hive2:// -n mikhail --silent=true --outputformat=tsv2 -f under-10.hql >under-10.tsv 2>under-10.log
tail -n +2 under-10.tsv | wc -l
head -n 6 under-10.tsv | cut -f1,3,6,7 | column -ts $'\t' | tee sample.txt
```

После пропуска заголовка остаётся `52874` строки. В TSV сохранены все 13 столбцов.

</details>

<details>
<summary>Терминал · повторить подсчёт, сумму и топ-5</summary>

```bash
cd ~/Developer/practice-3
cat retail.hql
beeline -u jdbc:hive2:// -n mikhail --silent=true -f retail.hql 2>retail.log | tee retail-result.txt
```

Проверить `52874`, `13123764.94` и пять строк рейтинга. У Michael Smith — `454`, у Michael Williams — `304`.

</details>

**Что сказать.** «Сумму считаю только по кредитным картам. Покупателей группирую по имени, поэтому полные тёзки попадают в одну группу».

### 5. Подтвердить выполнение в YARN

**Что показать.** Запрос рейтинга выполнился через MapReduce.

**Firefox.** На странице [Applications](http://localhost:8088/cluster/apps) прокрутить вправо до **Search**, ввести `SELECT customer_name`. Вернуться влево, нажать **ID** задания. Если список пуст после перезапуска, выполнить `retail.hql` из шага 4 и обновить страницу.

![Ссылка на задание, имя SQL-запроса и итоговый статус](web-yarn.png)

В **Application Overview** показать **MAPREDUCE**, **FINISHED** и **SUCCEEDED**.

![Тип приложения и успешное завершение](web-status.png)

<details>
<summary>Терминал · проверить последний запуск запроса</summary>

```bash
app=$(yarn application -list -appStates FINISHED 2>/dev/null |
  awk '/SELECT customer_name/ {print $1}' | sort | tail -1)
if [ -n "$app" ]; then
  yarn application -status "$app" 2>/dev/null | grep -E 'Application-Type|State|Final-State'
else
  echo 'Повторить retail.hql из шага 4'
fi
```

Ожидаются `MAPREDUCE`, `FINISHED` и `SUCCEEDED`.

</details>

**Что сказать.** «Один запрос Hive может породить несколько заданий MapReduce. В YARN видно состояние каждого».

<details>
<summary>Если попросят повторить создание базы и импорт</summary>

`setup.hql` заменяет содержимое учебных таблиц исходными четырьмя строками. Для обычного показа этот шаг пропустить.

```bash
cd ~/Developer/practice-3
hdfs dfs -mkdir -p /practice-3/retail
csv=Retail_Transactions_Dataset.csv
hdfs dfs -test -e "/practice-3/retail/$csv" || hdfs dfs -cp "/data/$csv" /practice-3/retail/
beeline -u jdbc:hive2:// -n mikhail --silent=true -f setup.hql 2>setup.log
beeline -u jdbc:hive2:// -n mikhail --silent=true -f import.hql 2>import.log | tee import-result.txt
```

После создания проверить таблицы по шагу 1 и счётчики по шагу 3.

</details>

## Контрольные вопросы

### Где Hive по умолчанию хранит метаданные?

Metastore хранит описания баз, таблиц, столбцов и путей к данным в реляционной базе. По умолчанию используется встроенная Apache Derby с каталогом `metastore_db` в рабочей папке. В виртуалке задал постоянный путь `/home/mikhail/.local/share/hive/metastore_db`, чтобы видеть одни и те же таблицы из любого каталога. Сами данные лежат в HDFS.

### Как в HiveQL обновить значение в строке?

Для таблицы с полной поддержкой ACID используется `UPDATE ... SET ... WHERE ...`. Например, `UPDATE posts SET p_text = 'New text' WHERE p_id = 1`. Для этого нужны транзакционная таблица с поддержкой обновлений и соответствующие настройки Hive. В этой работе у `posts` обычный режим. При повторном заполнении я заменяю все строки командой `INSERT OVERWRITE`.

### Какие виды соединений поддерживает HiveQL?

`INNER JOIN` возвращает совпадения. `LEFT OUTER JOIN` сохраняет все строки слева, `RIGHT OUTER JOIN` — справа, `FULL OUTER JOIN` — с обеих сторон. `CROSS JOIN` даёт все возможные пары. `LEFT SEMI JOIN` оставляет строки слева, для которых нашлось совпадение справа. В работе разница между `INNER JOIN` и `LEFT JOIN` видна на посте № 3.
