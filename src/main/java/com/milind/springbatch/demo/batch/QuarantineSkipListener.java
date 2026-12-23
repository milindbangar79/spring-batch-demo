package com.milind.springbatch.demo.batch;

import java.time.LocalDate;

import com.milind.springbatch.demo.model.Account;
import com.milind.springbatch.demo.model.Accrual;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.listener.SkipListener;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Pattern 5: every skipped account is recorded in {@code accrual_quarantine} for the morning report. */
public class QuarantineSkipListener implements SkipListener<Account, Accrual> {

    private static final Logger log = LoggerFactory.getLogger(QuarantineSkipListener.class);

    private final JdbcClient jdbc;
    private final LocalDate businessDate;

    public QuarantineSkipListener(JdbcClient jdbc, LocalDate businessDate) {
        this.jdbc = jdbc;
        this.businessDate = businessDate;
    }

    @Override
    public void onSkipInProcess(Account account, Throwable t) {
        log.warn("Quarantining account {}: {}", account.id(), t.getMessage());
        jdbc.sql("insert into accrual_quarantine (account_id, business_date, reason) values (?, ?, ?)")
                .params(account.id(), businessDate, t.getMessage())
                .update();
    }
}
