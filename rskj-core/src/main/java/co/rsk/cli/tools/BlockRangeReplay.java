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

import co.rsk.core.bc.BlockExecutor;
import co.rsk.core.bc.BlockResult;
import co.rsk.crypto.Keccak256;
import co.rsk.db.StateRootHandler;
import co.rsk.trie.TrieStore;
import co.rsk.trie.segbuild.SegbuildTrieStore;
import com.google.common.annotations.VisibleForTesting;
import org.ethereum.core.Block;
import org.ethereum.db.BlockStore;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;

/**
 * Re-executes a range of blocks that are already in a node's databases and checks that each one
 * still produces the state root its header claims.
 *
 * <p>This is the consensus check itself, with no command line and no printing around it, so that
 * the single-range tool ({@link ExecuteBlocks}) and the scheduler that runs many ranges at once
 * ({@link ExecuteBlocksAuto}) verify history the same way rather than each in its own way.
 *
 * <p>An instance belongs to one thread: it drives one {@link BlockExecutor} and, in the segbuild
 * case, one {@link SegbuildTrieStore}, neither of which is shared.
 *
 * <p>Nothing here is thrown to the caller. A chunk that cannot serve a node, a block missing from
 * the block store and a state root that does not match are all outcomes rather than failures,
 * because a caller replaying a hundred ranges has to be able to record one and carry on.
 */
public final class BlockRangeReplay {

    /** How a replay ended. Only {@link #COMPLETED} means the whole range was verified. */
    public enum Outcome {
        /** Every block in the range executed and matched its header's state root. */
        COMPLETED,
        /** A block or its parent is not in the block store, so the range could not be finished. */
        MISSING_BLOCK,
        /** A block produced no usable result -- an invalid transaction, or no final state. */
        REJECTED,
        /** A block's computed state root differs from its header's. This is the finding. */
        MISMATCH,
        /** The caller asked to stop, between blocks. Says nothing about the blocks not reached. */
        STOPPED,
        /** The store or the executor threw. A damaged chunk arrives here. */
        FAILED
    }

    /** What a replay did, and why it stopped. */
    public static final class Result {

        private final Outcome outcome;
        private final long blocksExecuted;
        private final long stoppedAt;
        private final String detail;
        private final Throwable cause;

        private Result(Outcome outcome, long blocksExecuted, long stoppedAt, String detail,
                       @Nullable Throwable cause) {
            this.outcome = outcome;
            this.blocksExecuted = blocksExecuted;
            this.stoppedAt = stoppedAt;
            this.detail = detail;
            this.cause = cause;
        }

        public Outcome getOutcome() {
            return outcome;
        }

        /** Blocks that executed and matched, which excludes the one the run stopped on. */
        public long getBlocksExecuted() {
            return blocksExecuted;
        }

        /** The block the run stopped on, or the last block of the range when it completed. */
        public long getStoppedAt() {
            return stoppedAt;
        }

        /** A sentence naming what happened, suitable for a log line. */
        public String getDetail() {
            return detail;
        }

        @Nullable
        public Throwable getCause() {
            return cause;
        }

        public boolean isCompleted() {
            return outcome == Outcome.COMPLETED;
        }

        /**
         * Whether this result is evidence that the code under test disagrees with history, as
         * opposed to evidence about the databases or about the run. Only a mismatch is: a missing
         * block is a gap in the snapshot, and a missing node is a damaged chunk.
         */
        public boolean isConsensusFinding() {
            return outcome == Outcome.MISMATCH;
        }

        @Override
        public String toString() {
            return outcome + " at " + stoppedAt + " after " + blocksExecuted + " blocks: " + detail;
        }
    }

    private final BlockExecutor blockExecutor;
    private final BlockStore blockStore;
    private final TrieStore trieStore;
    private final StateRootHandler stateRootHandler;

    @Nullable
    private final SegbuildTrieStore segbuildStore;

    public BlockRangeReplay(@Nonnull BlockExecutor blockExecutor, @Nonnull BlockStore blockStore,
                            @Nonnull TrieStore trieStore, @Nonnull StateRootHandler stateRootHandler) {
        this.blockExecutor = blockExecutor;
        this.blockStore = blockStore;
        this.trieStore = trieStore;
        this.stateRootHandler = stateRootHandler;
        this.segbuildStore = trieStore instanceof SegbuildTrieStore ? (SegbuildTrieStore) trieStore : null;
    }

    /**
     * Replays {@code [fromBlock..toBlock]} inclusive.
     *
     * @param saveState     persist the state each block produces; verifying does not need it
     * @param stopRequested asked before each block, so a caller can end the range early
     * @param blockDone     called with each block number that executed and matched
     */
    public Result replay(long fromBlock, long toBlock, boolean saveState,
                         @Nonnull BooleanSupplier stopRequested, @Nonnull LongConsumer blockDone) {
        long executed = 0;

        for (long n = fromBlock; n <= toBlock; n++) {
            if (stopRequested.getAsBoolean()) {
                return new Result(Outcome.STOPPED, executed, n, "stop requested before block " + n, null);
            }

            try {
                Result failure = replayOne(n, saveState);
                if (failure != null) {
                    return new Result(failure.outcome, executed, n, failure.detail, failure.cause);
                }
            } catch (RuntimeException e) {
                return new Result(Outcome.FAILED, executed, n,
                        "block " + n + " threw " + e.getClass().getSimpleName() + ": " + e.getMessage(), e);
            }

            executed++;
            blockDone.accept(n);
        }

        return new Result(Outcome.COMPLETED, executed, toBlock,
                "every state root from " + fromBlock + " to " + toBlock + " matched", null);
    }

    /**
     * @return null if the block executed and matched, otherwise a result carrying only the outcome
     * and its detail; the caller fills in the counters it owns.
     */
    @Nullable
    private Result replayOne(long n, boolean saveState) {
        Block block = blockStore.getChainBlockByNumber(n);

        if (block == null) {
            return failure(Outcome.MISSING_BLOCK, "block number " + n + " is not in the block store");
        }

        Block parent = blockStore.getBlockByHash(block.getParentHash().getBytes());

        if (parent == null) {
            return failure(Outcome.MISSING_BLOCK, "parent of block number " + n + " is not in the block store");
        }

        if (segbuildStore != null) {
            // One chunk at a time is the intended access pattern: a chunk is self-contained
            // for its own range, including the state root of the block before its first.
            segbuildStore.positionAt(n);
            segbuildStore.walkingStateRoot(parent.getStateRoot());
        }

        BlockResult blockResult = blockExecutor.execute(null, 0, block, parent.getHeader(), false, false, saveState);

        String rejection = rejectionReasonOf(blockResult);
        if (rejection != null) {
            // A rejected block carries no final state, so the state root comparison below would
            // fail with a NullPointerException and hide the reason it was rejected.
            return failure(Outcome.REJECTED, String.format("block number %d [%s] was rejected: %s",
                    n, block.getPrintableHash(), rejection));
        }

        Keccak256 stateRootHash = stateRootHandler.translate(block.getHeader());
        if (!Arrays.equals(blockResult.getFinalState().getHash().getBytes(), stateRootHash.getBytes())) {
            // A node the store could not serve is reported as a mismatch, because execution
            // treats the failed read as an invalid transaction. Say what really happened.
            if (segbuildStore != null && segbuildStore.getLastMiss() != null) {
                return failure(Outcome.FAILED, "block number " + n + " could not be executed: "
                        + segbuildStore.getLastMiss().getMessage());
            }
            return failure(Outcome.MISMATCH, "invalid state root block number " + n);
        }

        return null;
    }

    /**
     * Describes why execution produced no usable result, or null if it produced one.
     */
    @VisibleForTesting
    static String rejectionReasonOf(BlockResult blockResult) {
        if (blockResult == BlockResult.INTERRUPTED_EXECUTION_BLOCK_RESULT) {
            return "execution was interrupted by an invalid transaction";
        }

        if (blockResult == null || blockResult.getFinalState() == null) {
            return "execution produced no final state";
        }

        return null;
    }

    private static Result failure(Outcome outcome, String detail) {
        return new Result(outcome, 0, 0, detail, null);
    }

    /** The segbuild store behind this replay, or null when another backend is in use. */
    @Nullable
    public SegbuildTrieStore getSegbuildStore() {
        return segbuildStore;
    }

    public void flush() {
        trieStore.flush();
        blockStore.flush();
    }
}
