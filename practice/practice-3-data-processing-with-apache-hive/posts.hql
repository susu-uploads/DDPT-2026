USE user_posts;
SET hive.auto.convert.join=false;
SET hive.resultset.use.unique.column.names=false;

-- 1. Все посты
SELECT * FROM posts;

-- 2. Все оценки
SELECT * FROM likes;

-- 3. Посты пользователя user1
SELECT * FROM posts WHERE p_user = 'user1';

-- 4. Два поста старше десяти минут
SELECT * FROM posts
WHERE p_time < CURRENT_TIMESTAMP - INTERVAL '10' MINUTE
ORDER BY p_time
LIMIT 2;

-- 5. Количество постов
SELECT COUNT(*) AS num_posts FROM posts;

-- 6. Посты и поставленные им оценки
SELECT p.p_id, p.p_user, p.p_text, p.p_time, l.l_user, l.l_grade
FROM posts p INNER JOIN likes l ON p.p_id = l.p_id;

-- 7. Число лайков у постов с оценками
SELECT p_id, COUNT(*) AS num_likes
FROM likes
GROUP BY p_id
ORDER BY p_id;

-- 8. Средняя оценка каждого поста, включая посты без лайков
SELECT p.p_id, COALESCE(AVG(l.l_grade), 0.0) AS avg_grade
FROM posts p LEFT JOIN likes l ON p.p_id = l.p_id
GROUP BY p.p_id
ORDER BY p.p_id;
