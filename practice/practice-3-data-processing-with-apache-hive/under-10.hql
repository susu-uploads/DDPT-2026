USE user_posts;

-- 1. Все транзакции дешевле 10 у.е.
SELECT * FROM retail WHERE total_cost < 10;
