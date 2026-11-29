package edu.hse.concurrency.metrics;

import java.util.concurrent.atomic.LongAdder;

final class CounterImpl implements Counter {

    private final LongAdder adder = new LongAdder();

    @Override
    public void increment() {
        adder.increment();
    }

    @Override
    public long count() {
        return adder.sum();
    }
}