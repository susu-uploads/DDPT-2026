-- Импорт данных о розничных транзакциях
-- В HDFS я скопировал CSV из /data в отдельный каталог /practice-3/retail.
-- К этому каталогу подключил внешнюю таблицу retail_csv с 13 строковыми полями.
-- OpenCSVSerde читает список товаров в кавычках как одно поле, даже если внутри есть запятые.
-- В представлении retail исключил заголовок и преобразовал дату, номер, количество и сумму.
-- Для стоимости выбрал DECIMAL(12,2), чтобы сохранить точность до сотых.

USE user_posts;
SET hive.resultset.use.unique.column.names=false;

CREATE EXTERNAL TABLE IF NOT EXISTS retail_csv (
    transaction_id STRING, purchase_date STRING, customer_name STRING,
    product STRING, total_items STRING, total_cost STRING,
    payment_method STRING, city STRING, store_type STRING,
    discount_applied STRING, customer_category STRING,
    season STRING, promotion STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
STORED AS TEXTFILE
LOCATION '/practice-3/retail'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE OR REPLACE VIEW retail AS
SELECT CAST(transaction_id AS BIGINT) AS transaction_id,
       CAST(purchase_date AS TIMESTAMP) AS purchase_date,
       customer_name, product,
       CAST(total_items AS INT) AS total_items,
       CAST(total_cost AS DECIMAL(12,2)) AS total_cost,
       payment_method, city, store_type, discount_applied,
       customer_category, season, promotion
FROM retail_csv
WHERE transaction_id <> 'Transaction_ID';

SELECT COUNT(*) AS num_transactions, COUNT(total_cost) AS num_costs
FROM retail;

SELECT transaction_id, customer_name, product, total_cost FROM retail LIMIT 1;
