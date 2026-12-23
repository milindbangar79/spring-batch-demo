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
| `k8s/`, `Dockerfile` | Container image and Kubernetes manifests: ConfigMap, PVC, nightly CronJob, one-off Job |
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
| 5 | Skip bad data with a limit, retry transient errors | `faultTolerant()`, `LimitCheckingExceptionHierarchySkipPolicy({MissingRateException}, 200)`, `RetryPolicy` (3 retries on `TransientDataAccessException`), skip listener writes to quarantine | Skips are silent unless recorded and alerted on |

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

Because the DB is a file and Liquibase records the seed, the 5M rows are loaded once. Delete `./data` to reseed.
After a run, accounts carry the new `last_accrual_date`, so use a later `businessDate` for the next run.

## 9. Testing

`AccrualJobTest` is a `@SpringBootTest` on an in-memory H2 with 100,000 seeded rows (2 bad). JDBC statement logging is
turned on for the test so it can inspect the SQL the reader sends:

| Test | Proves |
|---|---|
| `seedsSyntheticRecords` | Liquibase DML loaded the expected rows and bad rows |
| `skipsBadRowsIntoQuarantine_andRerunIsHarmless` | Pattern 5 (2 skipped, 2 quarantined) and pattern 4 (rerun leaves total balance unchanged) |
| `crashThenRestartResumesWithoutDuplicates` | Pattern 4: earlier chunks stay committed, restart reads fewer rows than the whole table |
| `readerPagesByKeyNotOffset` | Pattern 3: captures the reader's page queries and asserts every one orders by `id`, none contains `OFFSET`, at least about one per chunk continues with `id > ?`, and all good rows were accrued (an OFFSET bug would skip about half of them while still reporting COMPLETED) |
| `jsonJobReadsAndWritesJson` | JSON reader, writer and skip path |

## 10. Scaling out with partitioning

Spring Batch partitioning splits one step into a manager and several worker steps, each working on its own slice.
Two flavours exist, and they are often confused:

| Flavour | Where workers run | Needs |
|---|---|---|
| **Local** (`TaskExecutorPartitionHandler`) | Threads in the same JVM | A thread pool. This is the default meaning of "partitioning" |
| **Remote** | Other JVMs or pods, driven by messages (Kafka, RabbitMQ) or a task launcher | Messaging, a shared job repository, a database every worker can reach |

Only remote partitioning is the "many small JVMs" model. **This is a design discussion; none of it is implemented.**

### Does the use case fit?

Yes. The data is exclusive per account, and every write is a primary-key update.

| Concern | Why it holds here |
|---|---|
| Overlapping reads | A Partitioner splits `accounts` by id range (min and max id divided by N). Each worker's keyset reader adds `id between :min and :max`, so ranges never overlap |
| Write conflicts | The writer is `update accounts ... where id = :id`, so partitions touch disjoint rows. The `last_accrual_date < :businessDate` guard still applies per row |
| Multiple inserts across partitions | The only inserts are quarantine rows, with auto-generated ids and no shared row, so partitions can insert in parallel |
| Restart | Each partition has its own step execution, so a restart reruns only partitions that failed or never finished |

```mermaid
flowchart TD
    M["Manager step<br/>ColumnRangePartitioner: min id, max id, N ranges"] --> P1["Worker 1<br/>id 1 to 1,250,000"]
    M --> P2["Worker 2<br/>id 1,250,001 to 2,500,000"]
    M --> P3["Worker 3<br/>id 2,500,001 to 3,750,000"]
    M --> P4["Worker 4<br/>id 3,750,001 to 5,000,000"]
    P1 & P2 & P3 & P4 --> DB[("accounts: disjoint key ranges<br/>accrual_quarantine: independent inserts")]
    M -. "step executions per partition" .-> JR[("BATCH_STEP_EXECUTION")]
```

### Caveats for this project

1. **H2 file mode.** H2 file mode allows one process at a time, so remote workers cannot share it. It also
   serializes writes, so even threaded partitions may gain little. A real gain needs a client/server database such as
   PostgreSQL.
2. **The database may be the bottleneck.** A step handled 5M rows in about 50 s on one thread. If the database is the
   limit, more workers add contention, not speed. This has not been measured.
3. **The skip limit is per worker step.** The limit of 200 would apply to each partition, so 4 partitions could skip
   up to 800 rows. A global cap needs a shared counter.
4. **Range balance.** Ids here are dense (1 to 5M), so min and max splitting is even. Sparse or skewed ids need
   splitting by row count.
5. **The JSON job.** One 260 MB JSON array cannot be split safely. Partitioning needs several input files, one per
   partition, each with its own output file.

**Recommendation:** add local partitioning first, with a configurable partition count and thread pool, on PostgreSQL,
and compare against the 50 s baseline. Go remote only if the database shows headroom that one JVM cannot use.

## 11. Scheduling on Kubernetes

The nightly run is a Kubernetes `CronJob`; each run is a short-lived pod that runs one Spring Batch job and exits.
Files are in `k8s/`, plus the `Dockerfile`.

```mermaid
flowchart LR
    CJ["CronJob accrual-daily<br/>0 22 * * * Asia/Kolkata<br/>concurrencyPolicy Forbid"] -->|creates| J["Job<br/>backoffLimit 2"]
    J --> Pod["Pod: java -jar app.jar<br/>businessDate = today"]
    Pod -->|mounts| PVC[("PVC accrual-data<br/>ReadWriteOnce, /data")]
    CM["ConfigMap accrual-config<br/>datasource URL, chunk size, skip limit"] -->|envFrom| Pod
    PVC --- H2[("H2 file batchdb<br/>accounts, quarantine, BATCH tables")]
    Op["Operator"] -->|"kubectl create -f k8s/job.yaml"| J2["One-off Job<br/>chosen businessDate"]
    J2 --> Pod2["Pod, same image and volume"]
```

| File | Purpose |
|---|---|
| `Dockerfile` | Multi-stage build: Maven on JDK 21, then the jar on a JRE 21 image, running as uid 1000 |
| `k8s/configmap.yaml` | Config as env vars through Spring relaxed binding (`SPRING_DATASOURCE_URL`, `BATCH_CHUNK_SIZE`, `BATCH_SKIP_LIMIT`), timezone and `-Xmx384m` |
| `k8s/pvc.yaml` | 5Gi `ReadWriteOnce` volume for the H2 file (about 371 MB with 5M rows) |
| `k8s/cronjob.yaml` | Nightly schedule at 22:00 IST (`timeZone` field), history limits, deadlines |
| `k8s/job.yaml` | One-off run for a chosen date (backfill or re-run after a fix) |
| `k8s/kustomization.yaml` | `kubectl apply -k k8s` installs the ConfigMap, PVC and CronJob |

How the scheduling settings map to the batch design:

| Setting | Reason |
|---|---|
| `concurrencyPolicy: Forbid` | Two runs must never overlap: H2 allows one process, and two accruals for one date would race |
| `command: ... businessDate=$(date +%F)` | The business date is the pod's local date, so every retry of the same night gets the same job parameters |
| `backoffLimit: 2`, `restartPolicy: Never` | A failed pod is retried as a new pod. Because the parameters are the same, Spring Batch resumes the failed execution from its last committed chunk (pattern 4) |
| `activeDeadlineSeconds: 7200` | Stops a hung run. The execution stays STARTED in the repository until `jobOperator.recover` is called (section 6) |
| `startingDeadlineSeconds: 3600` | A missed slot (for example a cluster outage) is skipped rather than run late |
| `ttlSecondsAfterFinished` | Old Job and pod objects are cleaned up. The batch metadata stays in the database |

Verified locally with the packaged jar and `./data`:

| Scenario | Result |
|---|---|
| Crash at account 100,000, then relaunch with the same `businessDate` (what a retry pod does) | Second run COMPLETED having read 4,901,000 rows, not 5,000,000: it resumed after the last committed chunk |
| Launch again after the date is COMPLETED | `JobInstanceAlreadyCompleteException`, process exit code 1 |

Consequences and limits:
- A completed date fails with exit code 1. So if a pod's job succeeded but something after it failed, the retry pod
  fails too. The history limits keep those failures visible.
- The 22:00 slot leaves about two hours of retries before midnight. A retry pod that starts after midnight computes a
  new date and would start a new job instance instead of resuming.
- The image has not been built and the manifests have not been applied to a cluster. Docker was not running and no
  cluster was available. `kubectl kustomize k8s` renders them, but schema validation needs a cluster.
- The image reference `ghcr.io/milindbangar79/spring-batch-demo:latest` is a placeholder. Build and push it, or change
  `image:` in the two manifests.
- H2 on a PVC suits a demo or a single-node setup. For production, point `SPRING_DATASOURCE_URL` at PostgreSQL and
  drop the PVC. Liquibase and the Batch schema initializer then run against it unchanged, but the H2-specific
  `SYSTEM_RANGE` seed would need a PostgreSQL equivalent (`generate_series`).

Deploy:
```
docker build -t ghcr.io/milindbangar79/spring-batch-demo:latest . && docker push ghcr.io/milindbangar79/spring-batch-demo:latest
kubectl apply -k k8s
kubectl create job --from=cronjob/accrual-daily accrual-test      # trigger the CronJob's pod template now
kubectl logs job/accrual-test -f
```

## 12. Known limitations

- Single JVM, single-threaded step. Partitioning is discussed in section 10 but not implemented.
- Quarantine writes are not deduplicated, so rerunning a date adds the same bad accounts again.
- No cleanup of `BATCH_*` metadata.
- The Kubernetes setup is untested on a cluster (section 11), and H2 limits it to one pod at a time.
- A rerun of an already COMPLETED date exits with code 1 rather than treating it as a no-op.
