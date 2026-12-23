package com.milind.springbatch.demo.model;

import java.math.BigDecimal;

/** A savings account. {@code annualRate} is null for the deliberately "broken" rows. */
public record Account(long id, BigDecimal balance, BigDecimal annualRate) {
}
