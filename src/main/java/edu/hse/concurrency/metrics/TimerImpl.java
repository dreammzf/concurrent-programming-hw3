package edu.hse.concurrency.metrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

final class TimerImpl implements Timer {

    private final long[] upperBoundsNanos;
    private final AtomicReference<TimerSnapshot> state;

    TimerImpl(long[] upperBoundsNanos) {
        this.upperBoundsNanos = upperBoundsNanos.clone();
        var initialBuckets = Collections.nCopies(this.upperBoundsNanos.length + 1, 0L);
        this.state = new AtomicReference<>(new TimerSnapshot(0, 0, 0, initialBuckets));
    }

    long[] upperBoundsNanos() {
        return upperBoundsNanos;
    }

    @Override
    public void record(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("nanos must be not negative: " + nanos);
        }
        while (true) {
            TimerSnapshot prev = state.get();
            var nextBuckets = new ArrayList<>(prev.cumulativeBuckets());

            for (int i = 0; i < upperBoundsNanos.length; i++) {
                if (nanos <= upperBoundsNanos[i]) {
                    nextBuckets.set(i, nextBuckets.get(i) + 1);
                }
            }
            int infIndex = upperBoundsNanos.length;
            nextBuckets.set(infIndex, nextBuckets.get(infIndex) + 1);

            TimerSnapshot next = new TimerSnapshot(
                    prev.count() + 1,
                    prev.totalNanos() + nanos,
                    Math.max(prev.maxNanos(), nanos),
                    nextBuckets
            );
            if (state.compareAndSet(prev, next)) {
                return;
            }
        }
    }

    @Override
    public TimerSnapshot snapshot() {
        return state.get();
    }
}