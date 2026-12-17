USE user_posts;
SET hive.resultset.use.unique.column.names=false;

-- 1. Число строк и первые пять покупок из полной выборки under-10.hql
SELECT COUNT(*) AS num_under_10 FROM retail WHERE total_cost < 10;

SELECT transaction_id, customer_name, total_cost, payment_method
FROM retail WHERE total_cost < 10 LIMIT 5;

-- 2. Общая стоимость покупок по кредитным картам
SELECT SUM(total_cost) AS credit_card_total
FROM retail WHERE payment_method = 'Credit Card';

-- 3. Пять покупателей с наибольшим числом транзакций
SELECT customer_name, COUNT(*) AS num_transactions
FROM retail
GROUP BY customer_name
ORDER BY num_transactions DESC, customer_name
LIMIT 5;
