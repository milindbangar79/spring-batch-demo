package com.milind.springbatch.demo.config;

import java.time.LocalDate;
import java.util.Set;

import com.milind.springbatch.demo.batch.CrashSwitch;
import com.milind.springbatch.demo.batch.InterestProcessor;
import com.milind.springbatch.demo.batch.JobSummaryListener;
import com.milind.springbatch.demo.batch.MissingRateException;
import com.milind.springbatch.demo.batch.QuarantineSkipListener;
import com.milind.springbatch.demo.model.Account;
import com.milind.springbatch.demo.model.Accrual;

import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.skip.LimitCheckingExceptionHierarchySkipPolicy;
import org.springframework.batch.infrastructure.item.json.JacksonJsonObjectMarshaller;
import org.springframework.batch.infrastructure.item.json.JacksonJsonObjectReader;
import org.springframework.batch.infrastructure.item.json.JsonFileItemWriter;
import org.springframework.batch.infrastructure.item.json.JsonItemReader;
import org.springframework.batch.infrastructure.item.json.builder.JsonFileItemWriterBuilder;
import org.springframework.batch.infrastructure.item.json.builder.JsonItemReaderBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Placeholder for file-based processing: reads accounts from a JSON array, applies the same interest
 * processor as the DB job, and writes the accruals to a JSON file. Replace the reader/writer wiring, the
 * model, or the processor to suit a real feed.
 *
 * <pre>
 * --job=jsonAccrualJob businessDate=2026-12-23 [inputFile=/path/in.json] [outputFile=/path/out.json]
 * </pre>
 */
@Configuration
public class JsonJobConfig {

    private static final String DEFAULT_INPUT = "sample/accounts.json";
    private static final String DEFAULT_OUTPUT = "target/output/accruals.json";

    @Bean
    Job jsonAccrualJob(JobRepository jobRepository, Step jsonAccrueInterest, JobSummaryListener summary) {
        return new JobBuilder("jsonAccrualJob", jobRepository)
                .listener(summary)
                .start(jsonAccrueInterest)
                .build();
    }

    @Bean
    Step jsonAccrueInterest(JobRepository jobRepository,
                            PlatformTransactionManager txManager,
                            JsonItemReader<Account> jsonAccountReader,
                            InterestProcessor interestProcessor,
                            JsonFileItemWriter<Accrual> jsonAccrualWriter,
                            QuarantineSkipListener quarantineListener,
                            @Value("${batch.chunk-size:1000}") int chunkSize,
                            @Value("${batch.skip-limit:200}") long skipLimit) {
        return new StepBuilder("jsonAccrueInterest", jobRepository)
                .<Account, Accrual>chunk(chunkSize)
                .transactionManager(txManager)
                .reader(jsonAccountReader)
                .processor(interestProcessor)
                .writer(jsonAccrualWriter)
                .faultTolerant()
                .skipPolicy(new LimitCheckingExceptionHierarchySkipPolicy(
                        Set.of(MissingRateException.class), skipLimit))
                .skipListener(quarantineListener)
                .build();
    }

    @Bean
    @StepScope
    JsonItemReader<Account> jsonAccountReader(@Value("#{jobParameters['inputFile']}") String inputFile) {
        Resource input = inputFile == null ? new ClassPathResource(DEFAULT_INPUT) : new FileSystemResource(inputFile);
        return new JsonItemReaderBuilder<Account>()
                .name("jsonAccountReader")
                .jsonObjectReader(new JacksonJsonObjectReader<>(Account.class))
                .resource(input)
                .build();
    }

    @Bean
    @StepScope
    JsonFileItemWriter<Accrual> jsonAccrualWriter(@Value("#{jobParameters['outputFile']}") String outputFile) {
        return new JsonFileItemWriterBuilder<Accrual>()
                .name("jsonAccrualWriter")
                .jsonObjectMarshaller(new JacksonJsonObjectMarshaller<>())
                .resource(new FileSystemResource(outputFile == null ? DEFAULT_OUTPUT : outputFile))
                .build();
    }
}
