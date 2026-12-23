package com.milind.springbatch.demo.tools;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Standalone generator for the JSON job's input: one JSON array of accounts, written as a stream so any
 * size fits in a small heap. Mirrors the SQL seed in {@code 002-seed-accounts.sql}: same balance and rate
 * formulas, and every 40,000th account has a null rate.
 *
 * <pre>
 * java -cp target/classes com.milind.springbatch.demo.tools.JsonAccountGenerator [count] [outputFile]
 * </pre>
 */
public final class JsonAccountGenerator {

    private JsonAccountGenerator() {
    }

    public static void main(String[] args) throws IOException {
        long count = args.length > 0 ? Long.parseLong(args[0]) : 5_000_000L;
        Path out = Path.of(args.length > 1 ? args[1] : "data/json/accounts-5m.json");
        if (out.getParent() != null) {
            Files.createDirectories(out.getParent());
        }
        try (BufferedWriter w = Files.newBufferedWriter(out, StandardCharsets.UTF_8)) {
            w.write("[\n");
            for (long id = 1; id <= count; id++) {
                long cents = 10_000 + (id * 7919) % 5_000_000;       // 100.00 - 50,099.99
                String rate = id % 40_000 == 0
                        ? "null"
                        : fixed4(50 + id % 400);                       // 0.0050 - 0.0449
                w.write("{\"id\":" + id + ",\"balance\":" + cents / 100 + "." + String.format("%02d", cents % 100)
                        + ",\"annualRate\":" + rate + "}" + (id < count ? ",\n" : "\n"));
            }
            w.write("]\n");
        }
        System.out.println("Wrote " + count + " accounts to " + out.toAbsolutePath());
    }

    private static String fixed4(long tenThousandths) {
        return "0." + String.format("%04d", tenThousandths);
    }
}
