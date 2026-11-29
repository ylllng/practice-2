-- Run once on an empty demo database. One transaction, seven row changes.
BEGIN;
INSERT INTO accounts VALUES (101, 'Анна', '2026-02-20 10:00+00');
INSERT INTO orders VALUES (501, 'создан', '2026-02-27 09:00+00');
UPDATE accounts SET owner_name='Ирина', effective_at='2026-03-03 12:00+00' WHERE id=101;
UPDATE orders SET status='подтверждён', effective_at='2026-02-28 15:00+00' WHERE id=501;
UPDATE orders SET status='отменён', effective_at='2026-03-04 11:30+00' WHERE id=501;
UPDATE accounts SET owner_name=owner_name WHERE id=101;
INSERT INTO accounts VALUES (102, 'Олег', '2026-02-25 08:00+00');
COMMIT;
DELETE FROM accounts WHERE id=102;
