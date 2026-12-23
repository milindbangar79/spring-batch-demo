package com.milind.springbatch.demo.batch;

import java.time.Duration;
import java.time.LocalDateTime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.stereotype.Component;

@Component
public class JobSummaryListener implements JobExecutionListener {

    private static final Logger log = LoggerFactory.getLogger(JobSummaryListener.class);

    @Override
    public void afterJob(JobExecution jobExecution) {
        assert jobExecution.getStartTime() != null;
        Duration took = Duration.between(jobExecution.getStartTime(), LocalDateTime.now());
        jobExecution.getStepExecutions().forEach(s -> log.info(
                "Step '{}' {}: read={}, written={}, skipped={}, commits={}, rollbacks={}, took={} ms",
                s.getStepName(), s.getStatus(), s.getReadCount(), s.getWriteCount(), s.getSkipCount(),
                s.getCommitCount(), s.getRollbackCount(), took.toMillis()));
    }
}
