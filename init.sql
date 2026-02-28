CREATE TABLE IF NOT EXISTS users (
  id SERIAL PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL
);

INSERT INTO users (name, email)
SELECT
  'user_' || g,
  'user_' || g || '@example.com'
FROM generate_series(1, 50000) AS g;

CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);
