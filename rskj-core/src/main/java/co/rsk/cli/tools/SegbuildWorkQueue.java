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

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Hands segbuild chunks out to worker threads, as many at a time as the memory budget holds.
 *
 * <p>Chunk sizes span more than three orders of magnitude, so a fixed worker count either leaves
 * most of the memory idle while small chunks run or overcommits it when a large one comes up. This
 * queue schedules by memory instead: a worker is admitted when its chunk's estimated footprint
 * still fits in what is left of the budget, and the budget is returned the moment that worker is
 * done, which lets the next ones in without waiting for a round to end.
 *
 * <p>The choice is greedy and deliberately not optimal. Among the chunks that fit, the largest is
 * taken first -- first-fit-decreasing, which packs well in practice and, more usefully here, gets
 * the chunks that can only run with company out of the way while there is still room for company.
 * Finding the true optimum would need every chunk's running time, which is not known until it has
 * run.
 *
 * <p>A chunk larger than the whole budget would otherwise never be admitted. Rather than silently
 * never finishing, it is run alone once nothing else is running, which is the most memory it can
 * ever be given. Over-budget admission is reported, never hidden.
 *
 * <p>All state is guarded by one lock. Workers block in {@link #take()} rather than polling.
 */
public final class SegbuildWorkQueue {

    /** One chunk's worth of work: the blocks to replay and what holding it is expected to cost. */
    public static final class Job {

        private final SegbuildChunk chunk;
        private final long fromBlock;
        private final long toBlock;
        private final long diskBytes;
        private final long memoryBytes;

        public Job(@Nonnull SegbuildChunk chunk, long fromBlock, long toBlock, long diskBytes, long memoryBytes) {
            this.chunk = chunk;
            this.fromBlock = fromBlock;
            this.toBlock = toBlock;
            this.diskBytes = diskBytes;
            this.memoryBytes = memoryBytes;
        }

        public SegbuildChunk getChunk() {
            return chunk;
        }

        public String getName() {
            return chunk.getDirectory().getFileName().toString();
        }

        public long getFromBlock() {
            return fromBlock;
        }

        public long getToBlock() {
            return toBlock;
        }

        /** Blocks this job replays, which is its chunk's range clipped to the run's scope. */
        public long getBlockCount() {
            return toBlock - fromBlock + 1;
        }

        /** The chunk's size on disk, which is what the memory estimate is derived from. */
        public long getDiskBytes() {
            return diskBytes;
        }

        /** What holding this chunk resident is estimated to cost, worker overhead included. */
        public long getMemoryBytes() {
            return memoryBytes;
        }

        @Override
        public String toString() {
            return String.format("%s [%d..%d] %d MB est", getName(), fromBlock, toBlock, memoryBytes >> 20);
        }
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition roomAvailable = lock.newCondition();

    /** Pending jobs, largest estimated footprint first. */
    private final List<Job> pending = new ArrayList<>();

    private final long budgetBytes;
    private final int maxWorkers;

    private long committedBytes;
    private int running;
    private int overBudgetAdmissions;
    private boolean stopped;

    /**
     * @param jobs        the work, in any order
     * @param budgetBytes memory the running workers may hold between them
     * @param maxWorkers  how many workers may run at once whatever the memory says; past the core
     *                    count more workers cost memory without adding throughput
     */
    public SegbuildWorkQueue(@Nonnull List<Job> jobs, long budgetBytes, int maxWorkers) {
        if (budgetBytes <= 0) {
            throw new IllegalArgumentException("memory budget must be positive, got " + budgetBytes);
        }
        if (maxWorkers <= 0) {
            throw new IllegalArgumentException("worker limit must be positive, got " + maxWorkers);
        }

        this.pending.addAll(jobs);
        this.pending.sort(Comparator.comparingLong(Job::getMemoryBytes).reversed()
                .thenComparingLong(Job::getFromBlock));
        this.budgetBytes = budgetBytes;
        this.maxWorkers = maxWorkers;
    }

    /**
     * Takes the next job that fits, waiting until one does.
     *
     * @return empty when there is no work left, or when the queue has been stopped
     */
    public Optional<Job> take() throws InterruptedException {
        lock.lock();
        try {
            while (true) {
                if (stopped || pending.isEmpty()) {
                    return Optional.empty();
                }

                Optional<Job> admitted = admit();
                if (admitted.isPresent()) {
                    return admitted;
                }

                roomAvailable.await();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Takes a job only if one can be admitted right now, without waiting.
     *
     * @return empty when no job fits in what is left of the budget, when the worker limit is
     * reached, when there is no work left, or when the queue has been stopped -- a caller that
     * needs to tell those apart asks {@link #getPending()}
     */
    public Optional<Job> tryTake() {
        lock.lock();
        try {
            if (stopped || pending.isEmpty()) {
                return Optional.empty();
            }
            return admit();
        } finally {
            lock.unlock();
        }
    }

    /** Admits a job if the budget and the worker limit allow one. Called under the lock. */
    private Optional<Job> admit() {
        if (running >= maxWorkers) {
            return Optional.empty();
        }

        int index = indexOfLargestThatFits();
        if (index >= 0) {
            return Optional.of(admit(index, false));
        }

        if (running == 0) {
            // Nothing fits and nothing is running, so waiting would wait forever. The smallest
            // pending job is the one closest to fitting; give it the whole budget to itself.
            return Optional.of(admit(pending.size() - 1, true));
        }

        return Optional.empty();
    }

    /** Returns a job's memory to the budget and wakes whoever can now be admitted. */
    public void release(@Nonnull Job job) {
        lock.lock();
        try {
            committedBytes -= job.getMemoryBytes();
            running--;
            roomAvailable.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Stops handing out work. Jobs already taken are unaffected; this only means that no further
     * job will be started, so a run can be wound down without abandoning what is in flight.
     */
    public void stop() {
        lock.lock();
        try {
            stopped = true;
            roomAvailable.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private Job admit(int index, boolean overBudget) {
        Job job = pending.remove(index);
        committedBytes += job.getMemoryBytes();
        running++;
        if (overBudget) {
            overBudgetAdmissions++;
        }
        return job;
    }

    /** Pending is sorted descending, so the first that fits is the largest that fits. */
    private int indexOfLargestThatFits() {
        long free = budgetBytes - committedBytes;
        for (int i = 0; i < pending.size(); i++) {
            if (pending.get(i).getMemoryBytes() <= free) {
                return i;
            }
        }
        return -1;
    }

    public long getBudgetBytes() {
        return budgetBytes;
    }

    /** Memory the running workers are expected to be holding. */
    public long getCommittedBytes() {
        lock.lock();
        try {
            return committedBytes;
        } finally {
            lock.unlock();
        }
    }

    public int getRunning() {
        lock.lock();
        try {
            return running;
        } finally {
            lock.unlock();
        }
    }

    public int getPending() {
        lock.lock();
        try {
            return pending.size();
        } finally {
            lock.unlock();
        }
    }

    /** How many jobs were admitted that do not fit the budget even on their own. */
    public int getOverBudgetAdmissions() {
        lock.lock();
        try {
            return overBudgetAdmissions;
        } finally {
            lock.unlock();
        }
    }

    public boolean isStopped() {
        lock.lock();
        try {
            return stopped;
        } finally {
            lock.unlock();
        }
    }
}
