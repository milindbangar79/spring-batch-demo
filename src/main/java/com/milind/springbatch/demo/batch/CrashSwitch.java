package com.milind.springbatch.demo.batch;

import java.util.concurrent.atomic.AtomicLong;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Demo/test hook for pattern 4: when set to an account id, the processor throws a non-skippable
 * error on that account, simulating a crash mid-run. Set with {@code --demo.crash-at-id=800000}.
 */
@Component
public class CrashSwitch {

    private final AtomicLong crashAtId;

    public CrashSwitch(@Value("${demo.crash-at-id:-1}") long crashAtId) {
        this.crashAtId = new AtomicLong(crashAtId);
    }

    public void set(long id) {
        crashAtId.set(id);
    }

    public void disarm() {
        crashAtId.set(-1);
    }

    public boolean shouldCrashOn(long accountId) {
        return crashAtId.get() == accountId;
    }
}
