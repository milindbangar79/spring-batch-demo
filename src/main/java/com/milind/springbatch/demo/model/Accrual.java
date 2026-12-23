package com.milind.springbatch.demo.model;

import java.math.BigDecimal;
import java.time.LocalDate;

/** One day of interest to credit to an account. */
public record Accrual(long accountId, BigDecimal interest, LocalDate businessDate) {
}
