CREATE DATABASE IF NOT EXISTS user_posts;
SHOW DATABASES;
USE user_posts;

CREATE TABLE IF NOT EXISTS posts (
    p_id BIGINT, p_user STRING, p_text STRING, p_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS likes (
    l_user STRING, p_id BIGINT, l_grade INT
);

INSERT OVERWRITE TABLE posts VALUES
    (1, 'user1', 'Funny Story',      TIMESTAMP '2024-08-26 15:28:55.636'),
    (2, 'user2', 'Cool Deal',        TIMESTAMP '2024-08-26 15:55:43.772'),
    (3, 'user4', 'Interesting Post', TIMESTAMP '2024-08-26 15:56:33.081'),
    (4, 'user5', 'Yet Another Blog', TIMESTAMP '2024-08-26 15:57:33.581');

INSERT OVERWRITE TABLE likes VALUES
    ('user1', 2, 2), ('user1', 4, 5), ('user3', 1, 4), ('user5', 1, 5);

SHOW TABLES;
