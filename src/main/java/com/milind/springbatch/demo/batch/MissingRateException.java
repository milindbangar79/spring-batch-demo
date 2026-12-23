package com.milind.springbatch.demo.batch;

/** Bad data (not an infrastructure failure): skippable up to the configured limit. */
public class MissingRateException extends RuntimeException {

    public MissingRateException(long accountId) {
        super("Account " + accountId + " has no annual rate");
    }
}
