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
import co.rsk.trie.segbuild.SegbuildLlwTrieStore;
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

    /**
     * Told about each block a survey passes over instead of stopping on.
     *
     * <p>A verification run ends its range at the first block it cannot execute, which is right
     * when the question is "does this range still agree with history" -- the answer is already no.
     * It is wrong when the question is "what is this chunk missing", because one stop reports one
     * node and says nothing about the rest. A survey answers the second question by recording the
     * failure and carrying on, which is sound here: every block executes from its parent's state
     * root, so a block that failed leaves nothing behind to corrupt the next one.
     */
    @FunctionalInterface
    public interface SurveyRecorder {

        /**
         * @param miss the node the chunk could not serve, or null when the block failed for some
         *             other reason -- a mismatch, or a transaction rejected on its own merits
         * @return true to carry on with the next block, false to end the range here
         */
        boolean found(long blockNumber, Outcome outcome, String detail,
                       @Nullable SegbuildTrieStore.SegbuildMissingNodeException miss);
    }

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
        FAILED,
        /**
         * A survey reached the end of the range, having recorded rather than stopped on whatever
         * it could not execute. Says nothing about whether the range agrees with history.
         */
        SURVEYED
    }

    /** What a replay did, and why it stopped. */
    public static final class Result {

        private final Outcome outcome;
        private final long blocksExecuted;
        private final long stoppedAt;
        private final String detail;
        private final Throwable cause;

        @Nullable
        private SegbuildTrieStore.SegbuildMissingNodeException miss;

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

        /** The node the chunk could not serve, when that is why this result exists. */
        @Nullable
        public SegbuildTrieStore.SegbuildMissingNodeException getMiss() {
            return miss;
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
    private final SegbuildLlwTrieStore llwStore;

    public BlockRangeReplay(@Nonnull BlockExecutor blockExecutor, @Nonnull BlockStore blockStore,
                            @Nonnull TrieStore trieStore, @Nonnull StateRootHandler stateRootHandler) {
        this.blockExecutor = blockExecutor;
        this.blockStore = blockStore;
        this.trieStore = trieStore;
        this.stateRootHandler = stateRootHandler;
        // A reads-only chunk is read through a store that also keeps what the replay writes,
        // because this loop re-seeds every block from the store using the parent's state root --
        // a node the previous block wrote. The chunk's own store is still wanted underneath, for
        // positioning and for the miss it records.
        this.llwStore = trieStore instanceof SegbuildLlwTrieStore ? (SegbuildLlwTrieStore) trieStore : null;
        if (llwStore != null) {
            this.segbuildStore = llwStore.getReads();
        } else {
            this.segbuildStore = trieStore instanceof SegbuildTrieStore ? (SegbuildTrieStore) trieStore : null;
        }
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
        return replay(fromBlock, toBlock, saveState, stopRequested, blockDone, null);
    }

    /**
     * Replays {@code [fromBlock..toBlock]} inclusive.
     *
     * @param survey when given, a block that cannot be executed is reported to it and the range
     *               carries on rather than ending; see {@link SurveyRecorder}
     */
    public Result replay(long fromBlock, long toBlock, boolean saveState,
                         @Nonnull BooleanSupplier stopRequested, @Nonnull LongConsumer blockDone,
                         @Nullable SurveyRecorder survey) {
        long executed = 0;
        long recorded = 0;

        for (long n = fromBlock; n <= toBlock; n++) {
            if (stopRequested.getAsBoolean()) {
                return new Result(Outcome.STOPPED, executed, n, "stop requested before block " + n, null);
            }

            Result failure;
            try {
                failure = replayOne(n, saveState);
            } catch (RuntimeException e) {
                failure = new Result(Outcome.FAILED, 0, 0,
                        "block " + n + " threw " + e.getClass().getSimpleName() + ": " + e.getMessage(), e);
            }

            if (failure != null) {
                // A block the store does not hold ends the range whatever the mode: every block
                // after it is missing too, and surveying them would report the snapshot's end as
                // thousands of gaps.
                if (survey == null || failure.outcome == Outcome.MISSING_BLOCK
                        || !survey.found(n, failure.outcome, failure.detail, failure.miss)) {
                    return new Result(failure.outcome, executed, n, failure.detail, failure.cause);
                }

                recorded++;
                continue;
            }

            executed++;
            blockDone.accept(n);
        }

        if (survey != null) {
            return new Result(Outcome.SURVEYED, executed, toBlock, String.format(
                    "surveyed %d to %d: %d blocks executed, %d recorded as unexecutable",
                    fromBlock, toBlock, executed, recorded), null);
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
        // Held so that a miss can be attributed to this block rather than to any earlier one.
        // The store's record of the last miss is sticky, so comparing identity is what
        // distinguishes "a node was missing while executing this block" from "a node was
        // missing at some point during this run".
        SegbuildTrieStore.SegbuildMissingNodeException missBefore =
                segbuildStore == null ? null : segbuildStore.getLastMiss();

        Block block = blockStore.getChainBlockByNumber(n);

        if (block == null) {
            return failure(Outcome.MISSING_BLOCK, "block number " + n + " is not in the block store");
        }

        Block parent = blockStore.getBlockByHash(block.getParentHash().getBytes());

        if (parent == null) {
            return failure(Outcome.MISSING_BLOCK, "parent of block number " + n + " is not in the block store");
        }

        if (llwStore != null) {
            // Advances the chunk and retires whatever has fallen out of the window or past its
            // recorded expiry. It positions the chunk underneath, so the branch below is not
            // also taken.
            llwStore.positionAt(n);
            segbuildStore.walkingStateRoot(parent.getStateRoot());
        } else if (segbuildStore != null) {
            // One chunk at a time is the intended access pattern: a chunk is self-contained
            // for its own range, including the state root of the block before its first.
            segbuildStore.positionAt(n);
            segbuildStore.walkingStateRoot(parent.getStateRoot());
        }

        co.rsk.trie.TrieReadContext.executingBlock(n);
        BlockResult blockResult;
        try {
            blockResult = blockExecutor.execute(null, 0, block, parent.getHeader(), false, false, saveState);
        } finally {
            co.rsk.trie.TrieReadContext.executingBlock(null);
        }

        String rejection = rejectionReasonOf(blockResult);
        if (rejection != null) {
            // A rejected block carries no final state, so the state root comparison below would
            // fail with a NullPointerException and hide the reason it was rejected.
            //
            // A node the chunk could not serve can arrive here rather than as a mismatch: the
            // read fails inside a transaction, the transaction is treated as invalid, and the
            // block is reported as interrupted. Saying only that a transaction was invalid would
            // send the reader hunting for a consensus divergence that is not there, so the miss
            // is named whenever one happened while this block was executing.
            SegbuildTrieStore.SegbuildMissingNodeException miss = missDuring(missBefore);
            if (miss != null) {
                return failure(Outcome.FAILED, String.format(
                        "block number %d [%s] could not be executed -- a transaction read a node "
                                + "the chunk does not hold, which execution reports as an invalid "
                                + "transaction: %s", n, block.getPrintableHash(), miss.getMessage()), miss);
            }

            return failure(Outcome.REJECTED, String.format("block number %d [%s] was rejected: %s",
                    n, block.getPrintableHash(), rejection));
        }

        Keccak256 stateRootHash = stateRootHandler.translate(block.getHeader());
        if (!Arrays.equals(blockResult.getFinalState().getHash().getBytes(), stateRootHash.getBytes())) {
            // A node the store could not serve is reported as a mismatch, because execution
            // treats the failed read as an invalid transaction. Say what really happened.
            SegbuildTrieStore.SegbuildMissingNodeException miss = missDuring(missBefore);
            if (miss != null) {
                return failure(Outcome.FAILED, "block number " + n + " could not be executed: "
                        + miss.getMessage(), miss);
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

    /**
     * The miss that happened while the current block executed, or null if none did.
     *
     * @param missBefore the store's last miss as it stood before the block started
     */
    @Nullable
    private SegbuildTrieStore.SegbuildMissingNodeException missDuring(
            @Nullable SegbuildTrieStore.SegbuildMissingNodeException missBefore) {
        if (segbuildStore == null) {
            return null;
        }

        SegbuildTrieStore.SegbuildMissingNodeException miss = segbuildStore.getLastMiss();
        return miss == missBefore ? null : miss;
    }

    private static Result failure(Outcome outcome, String detail) {
        return failure(outcome, detail, null);
    }

    private static Result failure(Outcome outcome, String detail,
                                  @Nullable SegbuildTrieStore.SegbuildMissingNodeException miss) {
        Result result = new Result(outcome, 0, 0, detail, null);
        result.miss = miss;
        return result;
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
