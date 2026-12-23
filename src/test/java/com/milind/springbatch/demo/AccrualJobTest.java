package com.milind.springbatch.demo;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;

import com.milind.springbatch.demo.batch.CrashSwitch;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/** 100,000 synthetic accounts (2 without a rate) instead of 1M, so the suite stays fast. */
@SpringBootTest(properties = {
        "spring.batch.job.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:accrual-it;DB_CLOSE_DELAY=-1",
        "spring.liquibase.parameters.seed.rows=100000"
})
class AccrualJobTest {

    private static final int ROWS = 100_000;
    private static final int BAD_ROWS = 2;

    @Autowired JobOperator jobOperator;
    @Autowired @Qualifier("accrualJob") Job accrualJob;
    @Autowired @Qualifier("jsonAccrualJob") Job jsonAccrualJob;
    @Autowired JdbcClient jdbc;
    @Autowired CrashSwitch crashSwitch;

    @BeforeEach
    void reset() {
        crashSwitch.disarm();
        jdbc.sql("update accounts set last_accrual_date = date '2026-12-22'").update();
        jdbc.sql("delete from accrual_quarantine").update();
    }

    @Test
    void seedsSyntheticRecords() {
        assertThat(count("select count(*) from accounts")).isEqualTo(ROWS);
        assertThat(count("select count(*) from accounts where annual_rate is null")).isEqualTo(BAD_ROWS);
    }

    @Test
    void skipsBadRowsIntoQuarantine_andRerunIsHarmless() throws Exception {
        JobExecution first = jobOperator.start(accrualJob, params("2026-12-23", "run", "1"));

        assertThat(first.getStatus()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(first.getStepExecutions().iterator().next().getSkipCount()).isEqualTo(BAD_ROWS);
        assertThat(count("select count(*) from accrual_quarantine")).isEqualTo(BAD_ROWS);
        assertThat(count("select count(*) from accounts where last_accrual_date = date '2026-12-23'"))
                .isEqualTo(ROWS - BAD_ROWS);

        String balances = "select sum(balance) from accounts";
        var before = jdbc.sql(balances).query(java.math.BigDecimal.class).single();
        jobOperator.start(accrualJob, params("2026-12-23", "run", "2")); // full accidental rerun
        var after = jdbc.sql(balances).query(java.math.BigDecimal.class).single();
        assertThat(after).isEqualByComparingTo(before); // no double interest
    }

    @Test
    void crashThenRestartResumesWithoutDuplicates() throws Exception {
        crashSwitch.set(60_000);
        JobParameters params = params("2026-12-24");
        JobExecution crashed = jobOperator.start(accrualJob, params);

        assertThat(crashed.getStatus()).isEqualTo(BatchStatus.FAILED);
        long done = count("select count(*) from accounts where last_accrual_date = date '2026-12-24'");
        assertThat(done).isBetween(50_000L, 60_000L); // earlier chunks stayed committed

        crashSwitch.disarm();
        JobExecution restarted = jobOperator.restart(crashed);

        assertThat(restarted.getStatus()).isEqualTo(BatchStatus.COMPLETED);
        // the failed chunk + everything after was processed; nothing re-read from row 1
        assertThat(restarted.getStepExecutions().iterator().next().getReadCount()).isLessThan(ROWS - 40_000);
        assertThat(count("select count(*) from accounts where last_accrual_date = date '2026-12-24'"))
                .isEqualTo(ROWS - BAD_ROWS);
    }

    @Test
    void jsonJobReadsAndWritesJson(@TempDir Path tmp) throws Exception {
        Path out = tmp.resolve("accruals.json");
        JobExecution exec = jobOperator.start(jsonAccrualJob, new JobParametersBuilder()
                .addString("businessDate", "2026-12-23")
                .addString("outputFile", out.toString())
                .toJobParameters());

        assertThat(exec.getExitStatus().getExitCode()).isEqualTo(ExitStatus.COMPLETED.getExitCode());
        String json = Files.readString(out);
        assertThat(json).contains("\"accountId\":1").contains("\"accountId\":5").doesNotContain("\"accountId\":3");
        assertThat(count("select count(*) from accrual_quarantine where account_id = 3")).isEqualTo(1);
    }

    private JobParameters params(String businessDate, String... extra) {
        JobParametersBuilder b = new JobParametersBuilder().addString("businessDate", businessDate);
        for (int i = 0; i < extra.length; i += 2) {
            b.addString(extra[i], extra[i + 1]);
        }
        return b.toJobParameters();
    }

    private long count(String sql) {
        return jdbc.sql(sql).query(Long.class).single();
    }
}
