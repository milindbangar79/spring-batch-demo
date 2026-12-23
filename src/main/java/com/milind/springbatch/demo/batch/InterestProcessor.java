package com.milind.springbatch.demo.batch;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;

import com.milind.springbatch.demo.model.Account;
import com.milind.springbatch.demo.model.Accrual;

import org.springframework.batch.infrastructure.item.ItemProcessor;

/** One day of interest: balance x rate / 365, HALF_EVEN. Shared by the DB and JSON jobs. */
public class InterestProcessor implements ItemProcessor<Account, Accrual> {

    private static final BigDecimal DAYS_IN_YEAR = BigDecimal.valueOf(365);

    private final LocalDate businessDate;
    private final CrashSwitch crashSwitch;

    public InterestProcessor(LocalDate businessDate, CrashSwitch crashSwitch) {
        this.businessDate = businessDate;
        this.crashSwitch = crashSwitch;
    }

    @Override
    public Accrual process(Account account) {
        if (crashSwitch.shouldCrashOn(account.id())) {
            throw new IllegalStateException("Simulated crash at account " + account.id());
        }
        if (account.annualRate() == null) {
            throw new MissingRateException(account.id());
        }
        BigDecimal interest = account.balance()
                .multiply(account.annualRate())
                .divide(DAYS_IN_YEAR, 4, RoundingMode.HALF_EVEN);
        return new Accrual(account.id(), interest, businessDate);
    }
}
