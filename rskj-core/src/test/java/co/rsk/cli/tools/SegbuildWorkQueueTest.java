/*
 * This file is part of RskJ
 * Copyright (C) 2026 RSK Labs Ltd.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Lesser General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
package co.rsk.cli.tools;

import co.rsk.trie.segbuild.SegbuildChunk;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The scheduling rule on its own: how much memory may be in flight, and what is admitted next.
 *
 * <p>Sizes here are in arbitrary units rather than bytes, because what is being checked is which
 * jobs run together, not how a chunk is measured.
 */
class SegbuildWorkQueueTest {

    @TempDir
    private Path root;

    private int nextIndex;

    private final Map<String, SegbuildWorkQueue.Job> taken = new HashMap<>();

    @BeforeEach
    void resetIndex() {
        nextIndex = 1;
        taken.clear();
    }

    /**
     * The worked example from the request: seven chunks sized 10, 20, 30, 40, 25, 35 and 5 against
     * a budget of 50. Greedy largest-first fills to the budget exactly twice before it has to
     * break the work up, and never holds more than 50 at once.
     */
    @Test
    void packsTheWorkedExampleWithoutEverExceedingTheBudget() {
        SegbuildWorkQueue queue = queueOf(50, 7, 10, 20, 30, 40, 25, 35, 5);

        assertEquals(List.of("40", "10"), takeAll(queue), "largest first, then what still fits");
        assertEquals(50, queue.getCommittedBytes());

        releaseAll(queue, "40", "10");
        assertEquals(List.of("35", "15"), takeAll(queueOf(50, 7, 35, 15)),
                "a pair that fills the budget exactly is taken as a pair");
    }

    /** Memory, not the worker count, is what limits how many run: small chunks run many at a time. */
    @Test
    void runsManySmallChunksAtOnce() {
        SegbuildWorkQueue queue = queueOf(100, 10, 5, 5, 5, 5, 5, 5);

        assertEquals(6, takeAll(queue).size());
        assertEquals(30, queue.getCommittedBytes());
        assertEquals(0, queue.getPending());
    }

    /** And the worker limit still binds when memory would allow more, because cores run out. */
    @Test
    void neverRunsMoreWorkersThanTheLimit() {
        SegbuildWorkQueue queue = queueOf(1000, 3, 5, 5, 5, 5, 5, 5);

        assertEquals(3, takeAll(queue).size());
        assertEquals(3, queue.getPending());
    }

    /** Releasing a worker's memory admits the next jobs at once, without waiting for a round. */
    @Test
    void releasingMemoryAdmitsWhatNowFits() {
        SegbuildWorkQueue queue = queueOf(50, 7, 40, 30, 20, 10);

        assertEquals(List.of("40", "10"), takeAll(queue));

        releaseAll(queue, "40");
        assertEquals(List.of("30"), takeAll(queue), "30 fits once 40 has gone, 10 is still held");

        releaseAll(queue, "10");
        assertEquals(List.of("20"), takeAll(queue));
    }

    /**
     * A chunk bigger than the whole budget has to run anyway -- it will never fit -- but only once
     * nothing else is holding memory, and it is counted so the run can say it happened.
     */
    @Test
    void runsAnOversizedChunkAloneRatherThanNeverRunningIt() {
        SegbuildWorkQueue queue = queueOf(50, 7, 80, 40);

        assertEquals(List.of("40"), takeAll(queue), "the one that fits goes first");
        assertEquals(0, queue.getOverBudgetAdmissions());

        releaseAll(queue, "40");

        assertEquals(List.of("80"), takeAll(queue), "and the oversized one then runs alone");
        assertEquals(1, queue.getOverBudgetAdmissions());
    }

    /** Taking blocks while nothing fits, and returns as soon as a release makes room. */
    @Test
    @Timeout(10)
    void waitsForRoomRatherThanReturningEmpty() throws Exception {
        SegbuildWorkQueue queue = queueOf(50, 7, 40, 30);

        SegbuildWorkQueue.Job first = queue.take().orElseThrow();
        assertEquals(40, first.getMemoryBytes(), "the largest that fits goes first");

        CountDownLatch waiting = new CountDownLatch(1);
        AtomicInteger taken = new AtomicInteger();
        Thread waiter = new Thread(() -> {
            waiting.countDown();
            try {
                queue.take().ifPresent(job -> taken.incrementAndGet());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        waiter.start();

        assertTrue(waiting.await(5, TimeUnit.SECONDS));
        Thread.sleep(200);
        assertEquals(0, taken.get(), "30 does not fit beside 40, so the waiter must still be waiting");

        queue.release(first);
        waiter.join(5000);
        assertEquals(1, taken.get(), "releasing 40 makes room for 30");
    }

    /** Stopping ends the handing out of work; what is already running is not touched. */
    @Test
    @Timeout(10)
    void stoppingEndsTheHandingOut() throws Exception {
        SegbuildWorkQueue queue = queueOf(50, 7, 40, 30, 20);

        assertEquals(40, queue.take().orElseThrow().getMemoryBytes());
        queue.stop();

        assertTrue(queue.take().isEmpty(), "no further work after a stop");
        assertTrue(queue.isStopped());
        assertEquals(1, queue.getRunning(), "the job already taken is still running");
    }

    @Test
    void refusesANonSenseBudgetOrWorkerCount() {
        assertThrows(IllegalArgumentException.class, () -> queueOf(0, 1, 10));
        assertThrows(IllegalArgumentException.class, () -> queueOf(10, 0, 10));
    }

    @Test
    void anEmptyQueueHandsOutNothing() throws Exception {
        SegbuildWorkQueue queue = new SegbuildWorkQueue(List.of(), 50, 2);

        assertTrue(queue.take().isEmpty());
        assertFalse(queue.isStopped());
    }

    // ------------------------------------------------------------- fixtures

    private SegbuildWorkQueue queueOf(long budget, int maxWorkers, long... sizes) {
        List<SegbuildWorkQueue.Job> jobs = new ArrayList<>();
        for (long size : sizes) {
            jobs.add(jobOf(size));
        }
        return new SegbuildWorkQueue(jobs, budget, maxWorkers);
    }

    /** A job whose estimated footprint is {@code size}, named after it so an order reads directly. */
    private SegbuildWorkQueue.Job jobOf(long size) {
        int index = nextIndex++;
        long firstBlock = index * 1000L;
        Path directory = root.resolve(String.format("%03d-%d-%d", index, firstBlock, firstBlock + 999));
        try {
            Files.createDirectories(directory.resolve(SegbuildChunk.SEALED_DIRECTORY));
            Files.writeString(directory.resolve(SegbuildChunk.SEGMENTS_MANIFEST), "");
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }

        SegbuildChunk chunk = SegbuildChunk.parse(directory).orElseThrow();
        return new SegbuildWorkQueue.Job(chunk, firstBlock, firstBlock + 999, size, size);
    }

    /** Everything the queue will hand out right now, by estimated size. */
    private List<String> takeAll(SegbuildWorkQueue queue) {
        List<String> names = new ArrayList<>();
        while (true) {
            Optional<SegbuildWorkQueue.Job> job = queue.tryTake();
            if (job.isEmpty()) {
                return names;
            }
            taken.put(String.valueOf(job.get().getMemoryBytes()), job.get());
            names.add(String.valueOf(job.get().getMemoryBytes()));
        }
    }

    private void releaseAll(SegbuildWorkQueue queue, String... names) {
        for (String name : names) {
            queue.release(taken.remove(name));
        }
    }
}
