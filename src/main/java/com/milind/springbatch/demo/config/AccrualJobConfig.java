package com.milind.springbatch.demo.config;

import java.time.LocalDate;
import java.util.Map;
import java.util.Set;

import javax.sql.DataSource;

import com.milind.springbatch.demo.batch.CrashSwitch;
import com.milind.springbatch.demo.batch.InterestProcessor;
import com.milind.springbatch.demo.batch.JobSummaryListener;
import com.milind.springbatch.demo.batch.MissingRateException;
import com.milind.springbatch.demo.batch.QuarantineSkipListener;
import com.milind.springbatch.demo.model.Account;
import com.milind.springbatch.demo.model.Accrual;

import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.skip.LimitCheckingExceptionHierarchySkipPolicy;
import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.database.JdbcPagingItemReader;
import org.springframework.batch.infrastructure.item.database.Order;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.infrastructure.item.database.builder.JdbcPagingItemReaderBuilder;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.DataClassRowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Daily interest accrual over 1,000,000 accounts, using the article's five patterns:
 * <ol>
 *   <li>Stream rows with a paging reader, never findAll()</li>
 *   <li>Commit per chunk and batch the writes</li>
 *   <li>Page by key (id &gt; :lastId), never OFFSET</li>
 *   <li>Restart resumes (JDBC job repository), rerun is harmless (idempotent update guard)</li>
 *   <li>Skip bad rows up to a limit (quarantine table), retry transient errors</li>
 * </ol>
 */
@Configuration
public class AccrualJobConfig {

    @Bean
    Job accrualJob(JobRepository jobRepository, Step accrueInterest, JobSummaryListener summary) {
        return new JobBuilder("accrualJob", jobRepository)
                .listener(summary)
                .start(accrueInterest)
                .build();
    }

    @Bean
    Step accrueInterest(JobRepository jobRepository,
                        PlatformTransactionManager txManager,
                        JdbcPagingItemReader<Account> accountReader,
                        InterestProcessor interestProcessor,
                        JdbcBatchItemWriter<Accrual> accrualWriter,
                        QuarantineSkipListener quarantineListener,
                        @Value("${batch.chunk-size:1000}") int chunkSize,
                        @Value("${batch.skip-limit:100}") long skipLimit) {
        return new StepBuilder("accrueInterest", jobRepository)
                .<Account, Accrual>chunk(chunkSize)
                // Explicit: Batch 6's chunk builder otherwise falls back to a resourceless transaction manager.
                .transactionManager(txManager)
                .reader(accountReader)
                .processor(interestProcessor)
                .writer(accrualWriter)
                .faultTolerant()
                .retryPolicy(RetryPolicy.builder()
                        .maxRetries(3)
                        .includes(Set.of(TransientDataAccessException.class))
                        .build())
                .skipPolicy(new LimitCheckingExceptionHierarchySkipPolicy(
                        Set.of(MissingRateException.class), skipLimit))
                .skipListener(quarantineListener)
                .build();
    }

    /** Pattern 1 + 3: keyset paging. Sort key = primary key, so each page starts after the last id read. */
    @Bean
    @StepScope
    JdbcPagingItemReader<Account> accountReader(DataSource dataSource,
            @Value("#{jobParameters['businessDate']}") String businessDate,
            @Value("${batch.chunk-size:1000}") int pageSize) throws Exception {
        return new JdbcPagingItemReaderBuilder<Account>()
                .name("accountReader")
                .dataSource(dataSource)
                .selectClause("select id, balance, annual_rate")
                .fromClause("from accounts")
                .whereClause("where last_accrual_date < :businessDate")
                .parameterValues(Map.of("businessDate", LocalDate.parse(businessDate)))
                .sortKeys(Map.of("id", Order.ASCENDING))
                .pageSize(pageSize)
                .rowMapper(new DataClassRowMapper<>(Account.class))
                .build();
    }

    @Bean
    @StepScope
    InterestProcessor interestProcessor(@Value("#{jobParameters['businessDate']}") String businessDate,
                                        CrashSwitch crashSwitch) {
        return new InterestProcessor(LocalDate.parse(businessDate), crashSwitch);
    }

    /**
     * Pattern 2 + 4: one JDBC batch per chunk. The {@code last_accrual_date < :businessDate} guard makes an
     * accidental full rerun a no-op, so nobody is paid twice.
     */
    @Bean
    JdbcBatchItemWriter<Accrual> accrualWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<Accrual>()
                .dataSource(dataSource)
                .sql("""
                        update accounts
                        set balance = balance + :interest, last_accrual_date = :businessDate
                        where id = :accountId and last_accrual_date < :businessDate""")
                .itemSqlParameterSourceProvider(a -> new MapSqlParameterSource()
                        .addValue("interest", a.interest())
                        .addValue("businessDate", a.businessDate())
                        .addValue("accountId", a.accountId()))
                .assertUpdates(false)
                .build();
    }

    @Bean
    @StepScope
    QuarantineSkipListener quarantineListener(JdbcClient jdbcClient,
            @Value("#{jobParameters['businessDate']}") String businessDate) {
        return new QuarantineSkipListener(jdbcClient, LocalDate.parse(businessDate));
    }
}
