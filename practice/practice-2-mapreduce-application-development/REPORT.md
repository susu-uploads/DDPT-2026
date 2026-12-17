# Практическая работа № 2. Разработка MapReduce-приложения

Бабушкин Михаил Вадимович, ЕТ-228. Технологии распределенной обработки данных.

## Что сделано

Запустил два приложения на Python через Hadoop Streaming в YARN. Первое нашло в трёх строках 12 слов, из них 5 разных без учёта регистра и пунктуации. Второе обработало миллион транзакций из HDFS и посчитало 3 000 343 вхождения товаров. Получился 81 вид товара. Два запуска дали одинаковый результат. Отдельно пересчитал частоты по локальному CSV и сверил результат для каждого товара.

## Как сдавать

### Что прикрепить

В [задание Moodle](https://edu.susu.ru/mod/assign/view.php?id=8720672) загрузить **PDF и два файла Python**.

- [БабушкинМВ-ЕТ228.pdf](БабушкинМВ-ЕТ228.pdf) — на страницах 2–4 показаны подсчёт слов, обработка CSV и ТОП-5 товаров. На страницах 5–6 видны результаты в YARN и HDFS.
- [product_mapper.py](product_mapper.py) — извлекает товары из поля `Product` и выводит единицу для каждого вхождения.
- [reducer.py](reducer.py) — суммирует вхождения каждого товара.

Команда сортировки и отбора первых пяти товаров показана на странице 4. По [условию](TASK.md) на 5 баллов нужно продемонстрировать оба приложения и ответить на три вопроса.

### Перед защитой

**Быстрый старт.** В Firefox внутри Ubuntu открыть `file:///home/mikhail/Developer/practice-2/REPORT.html`. На этой странице есть ссылки на все пять работ.

Открыть [результаты HDFS](http://localhost:9870/explorer.html#/practice-2) и [задания YARN](http://localhost:8088/cluster/apps). В третью вкладку через `Ctrl+L` вставить `file:///home/mikhail/Developer/practice-2/`. Ниже это **папка работы**. Файлы `.txt` показывают сохранённый вывод.

В HDFS открыть **words-…** (1) или **products-…** (2) с датой последнего запуска. Путь указан в строке `Output` файлов **words-result.txt** и **products-result.txt**.

![Каталоги с результатами подсчёта слов и товаров](web-folders.png)

<details>
<summary>Терминал · подготовка и запуск служб после перезагрузки</summary>

Открыть `Ctrl+Alt+T`. Все команды этой работы выполнять из одной папки.

```bash
cd ~/Developer/practice-2
jps
```

При отсутствии `NameNode`, `DataNode` и `SecondaryNameNode` запустить `start-dfs.sh`. При отсутствии `ResourceManager` и `NodeManager` выполнить `start-yarn.sh`.

```bash
hdfs dfsadmin -safemode wait
yarn node -list
hdfs dfs -ls /data/Retail_Transactions_Dataset.csv
hdfs dfs -ls -C /practice-2
```

Ожидаются один узел `RUNNING` и CSV размером 169 434 567 байт.

</details>

### 1. Подсчёт слов

**Что показать.** Три строки текста, 12 вхождений, пять разных слов.

**Firefox.** В папке работы открыть **words.txt**. В первой строке видны `Hadoop, HADOOP! hadoop?`, в последней — `Hadoop.`

В [HDFS](http://localhost:9870/explorer.html#/practice-2) выбрать **words-… → result → part-00000 → Head the file (first 32K)**. Внизу показать `4 hadoop`. Остальные четыре слова встретились по два раза.

![Содержимое part-00000 с результатом подсчёта слов](web-words.png)

<details>
<summary>Терминал · проверить локально и запустить в Hadoop</summary>

```bash
cd ~/Developer/practice-2
cat words.txt word_mapper.py
python3 word_mapper.py <words.txt | sort | python3 reducer.py
./run.sh words 2>words-result.log | tee words-result.txt
grep -E 'completed successfully|Map input records|Map output records|Reduce output records' words-result.log
```

Результаты совпадают. Счётчики — `3`, `12` и `5`. Команда `./run.sh words` запускает Hadoop Streaming и создаёт новую папку в HDFS.

</details>

**Что сказать.** «Mapper приводит слова к одному регистру и убирает пунктуацию. Reducer складывает единицы для каждого слова».

### 2. ★ Как чек превращается в пары

**Что показать.** Из первых двух покупок получаются восемь пар «товар, единица».

**Firefox.** В [исходных данных](http://localhost:9870/explorer.html#/data) нажать **Retail_Transactions_Dataset.csv → Head the file (first 32K)**. Найти поле **Product**. В папке работы открыть **mapper-result.txt** (1). `Ice Cream` остался одним товаром.

![Вывод Mapper и итоговый файл с пятью лидерами](web-files.png)

<details>
<summary>Терминал · разобрать два чека и сложить одинаковые ключи</summary>

```bash
cd ~/Developer/practice-2
csv=../practice-1/Retail_Transactions_Dataset.csv
head -n 3 "$csv"
cat product_mapper.py
head -n 3 "$csv" | python3 product_mapper.py | tee mapper-result.txt
cat reducer.py
printf 'Ice Cream\t1\nIce Cream\t1\nJam\t1\n' | python3 reducer.py
```

Mapper пропускает заголовок. В отдельном примере Reducer выдаёт `2 Ice Cream` и `1 Jam`.

</details>

**Что сказать.** «`csv.reader` сохраняет поле с запятыми целиком. Из списка в `row[3]` я выдаю по одной паре на каждое вхождение товара».

### 3. ★ Выполнение MapReduce в YARN

**Что показать.** Задание обработало весь CSV и успешно завершилось.

**Firefox.** В [Applications](http://localhost:8088/cluster/apps) прокрутить таблицу вправо, в **Search** ввести `streamjob`. Вернуться к левому краю. Нажать **ID** нужной строки. Имя `streamjob…jar` можно сверить с `products-result.txt`.

![Ссылка на запуск в левом столбце и статусы завершения](web-yarn.png)

В **Application Overview** показать тип **MAPREDUCE**, состояние **FINISHED** и итог **SUCCEEDED**. После перезапуска YARN история может быть пустой. Тогда запустить задачу командой ниже.

<details>
<summary>Firefox · показать ход работы, пока задача выполняется</summary>

Пока в строке **RUNNING**, обновить страницу. Справа в **Tracking UI** нажать **ApplicationMaster**.

![Поле Search и ссылка ApplicationMaster у выполняемой задачи](web-live.png)

Если ссылка не открылась, заменить в адресе только `DDPT-2026:8088` на `localhost:8088`, сохранив `/proxy/application_…/`. В **Active Jobs** показать **Maps Total = 3** и **Reduces Total = 1**. После завершения перейти к **ID**.

![Активное задание с тремя задачами Map и одной Reduce](web-active.png)

</details>

В папке работы открыть **counters.txt**. Миллион чеков и заголовок дали **3 000 343** пары и **81** вид товара.

![Счётчики исходных строк, пар и результатов Reduce](web-count.png)

<details>
<summary>Терминал · повторить расчёт на полном CSV и обновить счётчики</summary>

```bash
cd ~/Developer/practice-2
cat run.sh
./run.sh products 2>products-result.log | tee products-result.txt
grep -E 'Launched (map|reduce)|Map input records|Map output records|Reduce output records|Reduce input records|completed successfully' products-result.log | tee counters.txt
yarn application -list -appStates FINISHED 2>/dev/null | grep streamjob
```

Дождаться `completed successfully`. Каждый запуск получает новую папку. В `run.sh` команда `mapred streaming` передаёт исполнителям `product_mapper.py` и `reducer.py` через `-files`. При ошибке посмотреть `tail -n 20 products-result.log`.

</details>

**Что сказать.** «Три задачи Map прочитали части файла. Hadoop сгруппировал пары по товарам, одна задача Reduce посчитала суммы».

### 4. ★ Результат в HDFS и пять лидеров

**Что показать.** В HDFS хранится 81 строка с частотами товаров. Пять лидеров получены отдельной сортировкой.

**Firefox.** В [HDFS](http://localhost:9870/explorer.html#/practice-2) открыть **products-… → result**. Показать `_SUCCESS`. Нажать **part-00000 → Head the file (first 32K)**. В окне виден весь небольшой файл.

![Маркер успешного выполнения и файл с частотами](web-success.png)

В папке работы открыть **products-result.txt** (2 на снимке в шаге 2). Показать последние пять строк.

![Пять самых частых товаров после сортировки](web-top.png)

<details>
<summary>Терминал · получить топ-5 из результата последнего запуска</summary>

```bash
cd ~/Developer/practice-2
out=$(awk '/^Output:/ {print $2}' products-result.txt)
hdfs dfs -ls -C "$out"
hdfs dfs -cat "$out/part-*" | wc -l
hdfs dfs -cat "$out/part-*" | LC_ALL=C sort -k1,1nr | head -n 5
```

Ожидаются `81` строка и пять лидеров. Toothpaste — 73 324, Ice Cream — 37 094, Soap — 37 076, Jam — 36 956, Orange — 36 928.

</details>

**Что сказать.** «Сортирую строки по убыванию числа в первом поле. Чаще всего встречалась Toothpaste — 73 324 раза».

## Контрольные вопросы

### Что делает фаза map?

Обрабатывает входные записи независимо и создаёт пары «ключ, значение». Из строки `Hadoop, HADOOP!` получаются две пары `(hadoop, 1)`. Из одного чека получается столько пар, сколько элементов в списке товаров.

### Что делает фаза reduce?

Получает значения одного ключа и объединяет их. В этой работе складывает единицы и выводит сумму с названием. Например, для четырёх пар с ключом `hadoop` результат равен 4.

### Что происходит между map и reduce?

Hadoop определяет, какому reducer передать каждый ключ. Одинаковые ключи попадают к одному исполнителю, даже если пришли от разных mapper. При переносе и сортировке данных (shuffle и sort) значения одного ключа собираются вместе. Поэтому reducer может считать сумму по одной группе за раз.
