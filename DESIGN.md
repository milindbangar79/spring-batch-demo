# Design

End-of-day interest accrual over 5,000,000 accounts on Spring Boot 4.2.0 / Spring Batch 6, built from the article
*Stop Looping Over a Million Rows: 5 Batch Processing Patterns Senior Devs Use Instead*. A second job shows the
same pipeline over a JSON file.

Measured on this project (H2 file DB, `-Xmx256m`, 5,000,000 rows, 1,000-row chunks):

| Job | Read | Written | Skipped | Commits | Step time |
|---|---|---|---|---|---|
| `accrualJob` (DB) | 5,000,000 | 4,999,875 | 125 | 5,000 | about 50 s |
| `jsonAccrualJob` (260 MB file in, 333 MB out) | 5,000,000 | 4,999,875 | 125 | 5,000 | about 21 s |

The seed took about 33 s. The JSON input comes from `tools/JsonAccountGenerator`, a standalone class with the
same balance and rate formulas as the SQL seed.

## 1. Components

```mermaid
flowchart LR
    subgraph App["Spring Boot app"]
        Main[SpringBatchDemoApplication]
        subgraph Jobs["Job configs (config/)"]
            A[AccrualJobConfig<br/>accrualJob]
            J[JsonJobConfig<br/>jsonAccrualJob]
        end
        subgraph Batch["Batch components (batch/)"]
            P[InterestProcessor]
            Q[QuarantineSkipListener]
            S[JobSummaryListener]
            C[CrashSwitch]
            E[MissingRateException]
        end
        M[model: Account, Accrual]
    end
    Main --> Jobs
    A --> P & Q & S
    J --> P & Q & S
    P --> C
    P --> E
    A -. "reads and writes" .-> DB[(H2 file DB<br/>./data/batchdb)]
    Q --> DB
    J -.reads.-> IN[/sample/accounts.json/]
    J -.writes.-> OUT[/target/output/accruals.json/]
    LB[Liquibase] --> DB
    SB[Spring Batch<br/>schema initializer] --> DB
```

| Component | Responsibility |
|---|---|
| `AccrualJobConfig` | DB-to-DB job: paging reader, processor, JDBC batch writer, fault-tolerant chunk step |
| `JsonJobConfig` | File placeholder job: `JsonItemReader` to the same processor to `JsonFileItemWriter` |
| `InterestProcessor` | `balance x rate / 365`, scale 4, `HALF_EVEN`. Throws `MissingRateException` on a null rate |
| `QuarantineSkipListener` | Inserts each skipped account into `accrual_quarantine` |
| `JobSummaryListener` | Logs read/write/skip/commit/rollback counts after each job |
| `CrashSwitch` | Demo and test hook. Makes the processor throw a non-skippable error at a chosen account id |
| `JsonAccountGenerator` | Standalone tool that streams a JSON array of N accounts to a file, for the JSON job |
| `Account`, `Accrual` | Immutable records: input row and computed interest |

## 2. Data model and schema ownership

Two things create tables, and they do not overlap:

| Owner | Tables | How |
|---|---|---|
| **Liquibase** (`db/changelog/`) | `accounts`, `accrual_quarantine`, plus its own `DATABASECHANGELOG`, `DATABASECHANGELOGLOCK` | `001-schema.xml` (DDL), `002-seed-accounts.sql` (DML) |
| **Spring Batch** | `BATCH_JOB_INSTANCE`, `BATCH_JOB_EXECUTION`, `BATCH_JOB_EXECUTION_PARAMS`, `BATCH_JOB_EXECUTION_CONTEXT`, `BATCH_STEP_EXECUTION`, `BATCH_STEP_EXECUTION_CONTEXT` | `spring.batch.jdbc.initialize-schema: always` |

Spring Batch creates its own tables, as it did before. In Boot 4 this is done by the JDBC job repository from
`spring-boot-starter-batch-jdbc`, and the `initialize-schema` property decides whether it runs. The Batch 6
default job repository is resourceless, meaning it keeps nothing in the database. Without the JDBC starter
there would be no `BATCH_*` tables and no restart.

```mermaid
erDiagram
    accounts {
        BIGINT id PK
        VARCHAR account_no UK
        DECIMAL balance
        DECIMAL annual_rate "nullable: null = bad data"
        DATE last_accrual_date "idempotency guard"
    }
    accrual_quarantine {
        BIGINT id PK
        BIGINT account_id
        DATE business_date
        VARCHAR reason
        TIMESTAMP quarantined_at
    }
    BATCH_JOB_INSTANCE ||--o{ BATCH_JOB_EXECUTION : has
    BATCH_JOB_EXECUTION ||--o{ BATCH_STEP_EXECUTION : has
    accounts ||--o{ accrual_quarantine : "skipped rows"
```

**Seed (DML).** `002-seed-accounts.sql` is one set-based `INSERT ... SELECT ... FROM SYSTEM_RANGE(1, ${seed.rows})`.
Balances and rates are deterministic functions of the id. Every 40,000th account has a null rate, which gives 125 bad
rows per 5M, so the skip limit is 200. `seed.rows` defaults to 5,000,000 and tests override it to 100,000.

## 3. Patterns applied

| # | Article pattern | Implementation | Trade-off |
|---|---|---|---|
| 1 | Stream with a reader, not `findAll()` | `JdbcPagingItemReader`, page size = chunk size. Memory scales with the chunk | You write SQL |
| 2 | Commit per chunk, batch the writes | `chunk(1000)`, `JdbcBatchItemWriter` (one JDBC batch per chunk). Explicit `.transactionManager(txManager)`, because Batch 6 otherwise falls back to a resourceless one | Job is no longer all-or-nothing |
| 3 | Page by key, never OFFSET | `sortKeys(id ASC)`. Each page runs `where ... and id > :lastId order by id limit n` | Sort key must be unique and indexed (the PK) |
| 4 | Restart resumes, rerun is harmless | Persistent job repository (H2 file) saves reader position per commit. Writer guard `where last_accrual_date < :businessDate` makes a rerun a no-op | Metadata tables grow and need cleanup |
| 5 | Skip bad data with a limit, retry transient errors | `faultTolerant()`, `LimitCheckingExceptionHierarchySkipPolicy({MissingRateException}, 100)`, `RetryPolicy` (3 retries on `TransientDataAccessException`), skip listener writes to quarantine | Skips are silent unless recorded and alerted on |

Other design choices:
- **Shared processor.** The DB and JSON jobs use the same `InterestProcessor`, so file input is a different reader and writer, not a different job.
- **Step-scoped beans.** The reader, processor and listener are `@StepScope`, so they read `businessDate` from job parameters at step start.
- **Job parameters as strings.** `businessDate` is parsed with `LocalDate.parse`, so it works from the command line without a type suffix.
- **Job selection.** `spring.batch.job.name: ${job:accrualJob}`, switched with `--job=jsonAccrualJob`.

## 4. Sequence: normal run (`accrualJob`)

```mermaid
sequenceDiagram
    participant R as Boot job runner
    participant JR as JobRepository (BATCH_*)
    participant S as ChunkOrientedStep
    participant RD as JdbcPagingItemReader
    participant PR as InterestProcessor
    participant W as JdbcBatchItemWriter
    participant DB as accounts

    R->>JR: create JobInstance and JobExecution (businessDate)
    R->>S: execute step
    loop until reader returns null
        S->>S: begin transaction
        loop 1000 items
            S->>RD: read()
            RD->>DB: select ... where last_accrual_date < d and id > :lastId order by id limit 1000 (once per page)
            RD-->>S: Account
            S->>PR: process(Account)
            PR-->>S: Accrual
        end
        S->>W: write(1000 Accruals)
        W->>DB: update accounts set balance = balance + :interest, last_accrual_date = :d where id = :id and last_accrual_date < :d (JDBC batch)
        S->>JR: save step execution context (reader position)
        S->>S: commit
    end
    S-->>R: COMPLETED
    R->>JR: update job execution
```

The reader position and the chunk's writes commit in the same transaction. A crash can therefore lose at most one
chunk, never leave a position that disagrees with the data.

## 5. Sequence: bad row and transient error (pattern 5)

```mermaid
sequenceDiagram
    participant S as ChunkOrientedStep
    participant PR as InterestProcessor
    participant SP as SkipPolicy (limit 200)
    participant L as QuarantineSkipListener
    participant Q as accrual_quarantine
    participant W as Writer

    S->>PR: process(account with null rate)
    PR--xS: MissingRateException
    S->>SP: shouldSkip(MissingRateException, skipCount)?
    alt skipCount below limit
        SP-->>S: true
        S->>L: onSkipInProcess(account, ex)
        L->>Q: insert (account_id, business_date, reason)
        Note over S: item dropped, chunk continues
    else limit exceeded (upstream data problem)
        SP-->>S: false
        Note over S: step FAILED, job stops
    end
    S->>W: write(chunk)
    W--xS: TransientDataAccessException
    Note over S,W: RetryPolicy retries up to 3 times before failing the step
```

## 6. Sequence: crash, restart, rerun (pattern 4)

```mermaid
sequenceDiagram
    participant Op as Operator or test
    participant S as Step
    participant JR as JobRepository
    participant DB as accounts

    Op->>S: run businessDate=D
    S->>DB: chunks 1..N committed
    S--xS: non-skippable error mid chunk N+1 (rolled back)
    S->>JR: step and job marked FAILED
    Note over JR: reader position of chunk N is persisted

    alt Restart (same job parameters)
        Op->>JR: jobOperator.restart(failedExecution)
        JR->>S: resume from saved position
        S->>DB: remaining chunks only, no duplicates
        S-->>Op: COMPLETED
    else Process was SIGKILLed (stuck in STARTED)
        Op->>JR: jobOperator.recover(execution)
        Op->>JR: jobOperator.restart(execution)
    else Accidental full rerun after completion
        Op->>S: run again with a new identifying parameter
        S->>DB: update ... where last_accrual_date < D matches 0 rows
        Note over DB: balances unchanged, nobody paid twice
    end
```

`AccrualJobTest.crashThenRestartResumesWithoutDuplicates` covers the restart path. `recover()` is not exercised by
any test here.

## 7. Sequence: JSON job (`jsonAccrualJob`)

```mermaid
sequenceDiagram
    participant R as Job runner
    participant S as ChunkOrientedStep
    participant JRd as JsonItemReader (Jackson)
    participant PR as InterestProcessor
    participant JW as JsonFileItemWriter
    participant L as QuarantineSkipListener
    participant F as accruals.json

    R->>S: execute (businessDate, optional inputFile, outputFile)
    loop per chunk
        S->>JRd: read() from sample/accounts.json
        JRd-->>S: Account
        S->>PR: process
        alt rate present
            PR-->>S: Accrual
        else rate null
            PR--xS: MissingRateException
            S->>L: skip, insert into accrual_quarantine
        end
        S->>JW: write(chunk)
        JW->>F: append JSON array elements
    end
```

The JSON job is a placeholder (the reader streams the array, so a 5M-record file runs in a 256 MB heap): it has no retry policy and does not touch `accounts`. Swap the reader and writer,
or the `Account` and `Accrual` records, to match a real feed.

## 8. Startup flow

```mermaid
flowchart TD
    A[App starts] --> B["Hikari pool on jdbc:h2:file"]
    B --> C["Liquibase: 001-schema.xml"]
    C --> D["Liquibase: 002 seed, seed.rows = 5,000,000 rows<br/>runs once, recorded in DATABASECHANGELOG"]
    B --> E["Spring Batch schema initializer<br/>creates BATCH tables"]
    D & E --> F[Boot job runner runs the job named by spring.batch.job.name]
    F --> G[Process exits when the job ends]
```

Because the DB is a file and Liquibase records the seed, the 1M rows are loaded once. Delete `./data` to reseed.
After a run, accounts carry the new `last_accrual_date`, so use a later `businessDate` for the next run.

## 9. Testing

`AccrualJobTest` is a `@SpringBootTest` on an in-memory H2 with 100,000 seeded rows (2 bad):

| Test | Proves |
|---|---|
| `seedsSyntheticRecords` | Liquibase DML loaded the expected rows and bad rows |
| `skipsBadRowsIntoQuarantine_andRerunIsHarmless` | Pattern 5 (2 skipped, 2 quarantined) and pattern 4 (rerun leaves total balance unchanged) |
| `crashThenRestartResumesWithoutDuplicates` | Pattern 4: earlier chunks stay committed, restart reads fewer rows than the whole table |
| `jsonJobReadsAndWritesJson` | JSON reader, writer and skip path |

## 10. Known limitations

- Single JVM, single-threaded step. Multi-threaded steps or partitioning are not implemented.
- No scheduler. Jobs run once per launch.
- Quarantine writes are not deduplicated, so rerunning a date adds the same bad accounts again.
- No cleanup of `BATCH_*` metadata.
- Pattern 3 is applied through the reader's sort key. Nothing in the tests checks the generated SQL, only the outcome.
