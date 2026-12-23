# spring-batch-demo

End-of-day interest accrual over **1,000,000 accounts** with Spring Boot 4 / Spring Batch 6, built from the
article *Stop Looping Over a Million Rows: 5 Batch Processing Patterns*.

| # | Pattern | Where |
|---|---------|-------|
| 1 | Stream with a paging reader, not `findAll()` | `AccrualJobConfig.accountReader` |
| 2 | Commit per chunk (1,000) + JDBC batch writes | `AccrualJobConfig.accrueInterest` / `accrualWriter` |
| 3 | Page by key (`id > :lastId`), never `OFFSET` | `sortKeys(id ASC)` on the reader |
| 4 | Restart resumes, rerun is harmless | file-based H2 job repository + `last_accrual_date < :businessDate` guard |
| 5 | Skip bad rows (limit 100) + quarantine, retry transient errors | `faultTolerant()`, `QuarantineSkipListener` |

## Data
H2 in file mode (`./data/batchdb`). Liquibase creates the tables and `002-seed-accounts.sql` (DML) inserts
`${seed.rows}` (1,000,000) synthetic accounts in one set-based statement; every 40,000th account has no rate
(25 bad rows). Delete `./data` to reseed.

## Run
```
# DB job (1M rows)
mvn spring-boot:run -Dspring-boot.run.arguments="businessDate=2026-12-23"

# JSON placeholder job: reads sample/accounts.json (or inputFile=...), writes target/output/accruals.json
mvn spring-boot:run -Dspring-boot.run.arguments="--job=jsonAccrualJob businessDate=2026-12-23"

# Demo restart: simulate a crash at account 800000 (restart itself is verified in AccrualJobTest via jobOperator.restart)
mvn spring-boot:run -Dspring-boot.run.arguments="businessDate=2026-12-24 --demo.crash-at-id=800000"
```
Re-running a COMPLETED `businessDate` is refused by Spring Batch; a new run id with the same date is a no-op.

`mvn test` runs the pattern tests on a 100k-row dataset.
