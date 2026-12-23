--liquibase formatted sql

--changeset spring-batch-demo:003-seed-accounts runInTransaction:true
--comment: DML - synthetic accounts (${seed.rows} rows). Set-based via SYSTEM_RANGE so millions of rows load in seconds.
--comment: balance 100.00 - 50,099.99 (deterministic); rate 0.50% - 4.49%; every 40,000th account has NO rate (125 bad rows per 5M).
INSERT INTO accounts (id, account_no, balance, annual_rate, last_accrual_date)
SELECT x,
       'ACC-' || LPAD(CAST(x AS VARCHAR), 9, '0'),
       CAST(100 + MOD(x * 7919, 5000000) / 100.0 AS DECIMAL(19,4)),
       CASE WHEN MOD(x, 40000) = 0 THEN NULL
            ELSE CAST(0.005 + MOD(x, 400) / 10000.0 AS DECIMAL(9,6)) END,
       DATE '2026-12-22'
FROM SYSTEM_RANGE(1, ${seed.rows});
--rollback DELETE FROM accounts;
