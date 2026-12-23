# spring-batch-demo

End-of-day interest accrual over **5,000,000 accounts** with Spring Boot 4 / Spring Batch 6, built from the
article *Stop Looping Over a Million Rows: 5 Batch Processing Patterns*.

| # | Pattern | Where |
|---|---------|-------|
| 1 | Stream with a paging reader, not `findAll()` | `AccrualJobConfig.accountReader` |
| 2 | Commit per chunk (1,000) + JDBC batch writes | `AccrualJobConfig.accrueInterest` / `accrualWriter` |
| 3 | Page by key (`id > :lastId`), never `OFFSET` | `sortKeys(id ASC)` on the reader |
| 4 | Restart resumes, rerun is harmless | file-based H2 job repository + `last_accrual_date < :businessDate` guard |
| 5 | Skip bad rows (limit 200) + quarantine, retry transient errors | `faultTolerant()`, `QuarantineSkipListener` |

## Data
H2 in file mode (`./data/batchdb`). Liquibase creates the tables and `002-seed-accounts.sql` (DML) inserts
`${seed.rows}` (5,000,000) synthetic accounts in one set-based statement; every 40,000th account has no rate
(125 bad rows, under the skip limit of 200). Delete `./data` to reseed.

## Run
```
# DB job (5M rows)
mvn spring-boot:run -Dspring-boot.run.arguments="businessDate=2026-12-23"

# JSON placeholder job: reads sample/accounts.json (or inputFile=...), writes target/output/accruals.json
mvn spring-boot:run -Dspring-boot.run.arguments="--job=jsonAccrualJob businessDate=2026-12-23"

# JSON job at scale: generate one 5M-record file (260 MB), then process it
mvn compile && java -cp target/classes com.milind.springbatch.demo.tools.JsonAccountGenerator 5000000 data/json/accounts-5m.json
mvn spring-boot:run -Dspring-boot.run.arguments="--job=jsonAccrualJob businessDate=2026-12-23 inputFile=data/json/accounts-5m.json outputFile=data/json/accruals-5m.json"

# Demo restart: simulate a crash at account 800000 (restart itself is verified in AccrualJobTest via jobOperator.restart)
mvn spring-boot:run -Dspring-boot.run.arguments="businessDate=2026-12-24 --demo.crash-at-id=800000"
```
Re-running a COMPLETED `businessDate` is refused by Spring Batch; a new run id with the same date is a no-op.

`mvn test` runs the pattern tests on a 100k-row dataset.

## Kubernetes
`Dockerfile` and `k8s/` run the job nightly as a CronJob (22:00 IST, no overlapping runs) with a one-off `Job` for
manual dates. See DESIGN.md section 11 for the settings and what has and has not been verified.
```
kubectl apply -k k8s
kubectl create -f k8s/job.yaml   # manual run for the date set in the file
```
