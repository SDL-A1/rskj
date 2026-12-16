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

import co.rsk.cli.PicoCliToolRskContextAware;
import co.rsk.trie.segbuild.SegbuildChunk;
import co.rsk.trie.segbuild.SegbuildChunkIndex;
import co.rsk.trie.segbuild.SegbuildResidentChunk;
import co.rsk.trie.segbuild.SegbuildTrieStore;
import co.rsk.util.NodeStopper;
import com.google.common.annotations.VisibleForTesting;
import org.ethereum.db.BlockStore;
import picocli.CommandLine;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.io.PrintWriter;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Replays the whole segbuild set, running as many chunks at once as memory holds.
 *
 * <p>{@link ExecuteBlocks} replays one range in one thread, which leaves a machine with memory to
 * spare doing one chunk at a time. The work is embarrassingly parallel -- chunks are
 * self-contained, share nothing, and can be replayed in any order -- so the only real question is
 * how many to hold at once. That is a memory question, not a core-count one: chunk sizes here run
 * from 2 MB to 2.7 GB, so a fixed worker count is wrong at both ends.
 *
 * <p>This tool answers it by scheduling against a memory budget. Each chunk's footprint is
 * estimated from its size on disk, {@link SegbuildWorkQueue} admits workers while their estimates
 * still fit, and a worker's budget is returned as soon as it finishes, so small chunks run several
 * at a time and the largest run alone without anyone having planned a schedule.
 *
 * <p><b>It writes to no database.</b> Every context is opened read-only, like {@link ExecuteBlocks}
 * without {@code --allowWrites}; the only files written are this tool's own run state.
 *
 * <p>A full-chain replay takes hours, so the run is interruptible and resumable: completed chunks
 * are recorded under {@code --stateDir}, a later run skips them, and touching {@code STOP} in that
 * directory -- or pressing Ctrl-C -- ends the run at the next block boundary rather than at the
 * next chunk boundary.
 *
 * <h2>Exit codes</h2>
 * <ul>
 *   <li>{@code 0} -- every chunk in scope completed and every state root matched.</li>
 *   <li>{@code 1} -- a state root did not match, or a chunk could not be replayed.</li>
 *   <li>{@code 2} -- the run was stopped before it finished, having found nothing.</li>
 * </ul>
 */
@CommandLine.Command(name = "execute-blocks-auto", mixinStandardHelpOptions = true,
        version = "execute-blocks-auto 1.0",
        description = "Replays every segbuild chunk, as many at a time as memory holds")
public class ExecuteBlocksAuto extends PicoCliToolRskContextAware {

    /** Fallback when the JVM reports no useful heap maximum. */
    private static final long DEFAULT_BUDGET_MB = 4096;

    /** Resident footprint per byte of chunk on disk. See {@link #estimateMemoryBytes}. */
    private static final double DEFAULT_SIZE_FACTOR = 1.15;

    /** Per-worker cost that does not scale with the chunk. See {@link #estimateMemoryBytes}. */
    private static final long DEFAULT_OVERHEAD_MB = 700;

    /** How long a shutdown hook waits for the workers before giving up on a tidy stop. */
    private static final long SHUTDOWN_GRACE_MILLIS = 120_000;

    /** How often the stop flag is looked for, which bounds how late a stop is noticed. */
    private static final long STOP_POLL_MILLIS = 2000;

    private static final String STOP_FILE = "STOP";
    private static final String DONE_DIRECTORY = "done";
    private static final String FINDINGS_FILE = "findings.log";

    @CommandLine.Option(names = {"-sd", "--segbuildDir"}, required = true,
            description = "Root directory of the segbuild chunk set.")
    private String segbuildDir;

    @CommandLine.Option(names = {"-fb", "--fromBlock"},
            description = "First block to replay (default: the first block the set covers).")
    private Long fromBlockNumber;

    @CommandLine.Option(names = {"-tb", "--toBlock"},
            description = "Last block to replay (default: the last block the set covers, or the "
                    + "last block the block store holds, whichever is lower).")
    private Long toBlockNumber;

    @CommandLine.Option(names = {"-mm", "--maxMemoryMb"},
            description = "Memory the workers may hold between them, in MB (default: this JVM's "
                    + "maximum heap less --reserveMb). Resident chunks are heap arrays, so the "
                    + "heap maximum is the real ceiling: raise -Xmx to raise this.")
    private Long maxMemoryMb;

    @CommandLine.Option(names = {"-rm", "--reserveMb"}, defaultValue = "512",
            description = "Held back from the budget for everything that is not a worker "
                    + "(default: ${DEFAULT-VALUE} MB).")
    private long reserveMb;

    @CommandLine.Option(names = {"-mw", "--maxWorkers"},
            description = "Workers to run at once whatever the memory allows (default: the "
                    + "available processor count). Beyond roughly the core count another worker "
                    + "costs memory without adding throughput.")
    private Integer maxWorkers;

    @CommandLine.Option(names = {"-wo", "--overheadMb"}, defaultValue = "" + DEFAULT_OVERHEAD_MB,
            description = "Per-worker cost that does not scale with the chunk, in MB "
                    + "(default: ${DEFAULT-VALUE}). Covers the worker's own databases, caches and "
                    + "the objects a replay materialises.")
    private long overheadMb;

    @CommandLine.Option(names = {"-sf", "--sizeFactor"}, defaultValue = "" + DEFAULT_SIZE_FACTOR,
            description = "Resident bytes expected per byte of chunk on disk "
                    + "(default: ${DEFAULT-VALUE}).")
    private double sizeFactor;

    @CommandLine.Option(names = {"-st", "--stateDir"}, defaultValue = "execute-blocks-auto",
            description = "Where completed chunks, findings and the stop flag are kept "
                    + "(default: ${DEFAULT-VALUE}). This is the only thing the tool writes.")
    private String stateDir;

    @CommandLine.Option(names = {"-r", "--resume"}, arity = "1", defaultValue = "true",
            description = "Skip chunks already recorded as completed in --stateDir "
                    + "(default: ${DEFAULT-VALUE}).")
    private boolean resume;

    @CommandLine.Option(names = {"-ps", "--progressSeconds"}, defaultValue = "60",
            description = "How often to log progress, in seconds (default: ${DEFAULT-VALUE}).")
    private long progressSeconds;

    @CommandLine.Option(names = {"-dr", "--dryRun"}, defaultValue = "false",
            description = "Print the work, its memory estimates and what would start first, then "
                    + "exit without opening a database (default: ${DEFAULT-VALUE}).")
    private boolean dryRun;

    @CommandLine.Option(names = {"-sv", "--survey"}, defaultValue = "false",
            description = "Record what a chunk cannot serve and carry on to the next block, "
                    + "instead of ending the chunk at its first failure (default: ${DEFAULT-VALUE}). "
                    + "Turns the run from a verification into an enumeration: one pass lists every "
                    + "node the set is missing rather than one node per chunk. Use a state "
                    + "directory of its own, because a surveyed chunk is recorded as done without "
                    + "having been verified.")
    private boolean survey;

    @CommandLine.Option(names = {"-gf", "--gapFile"},
            description = "Where a survey writes what it found (default: gaps.tsv under "
                    + "--stateDir). Tab-separated, block first and chunk second, which is the "
                    + "work-list format rustock's repair_segments reads; the node, state root and "
                    + "key follow in further columns, which that tool ignores.")
    private String gapFile;

    @CommandLine.Option(names = {"-mg", "--maxGaps"}, defaultValue = "2000000",
            description = "Stop recording after this many distinct gaps (default: ${DEFAULT-VALUE}). "
                    + "A cap keeps a pathological run from filling the disk; the work list stays "
                    + "usable, since repairing any affected block repairs the chunk's walk to it.")
    private long maxGaps;

    @CommandLine.Option(names = {"-sb", "--segbuildFallback"}, defaultValue = "false",
            description = "Serve a node a chunk does not hold from the node's own unitrie instead "
                    + "of failing (default: ${DEFAULT-VALUE}). Needs a unitrie under the database "
                    + "directory, and every worker opens its own.")
    private boolean segbuildFallback;

    @CommandLine.Option(names = {"-sl", "--segbuildLlw"}, defaultValue = "false",
            description = "Read a reduced (reads-only) chunk set, keeping the nodes each replay "
                    + "writes: the last n blocks of them plus the long-lived ones that chunk's "
                    + "LLW listing names, where n is its own R+LLW:<n> in MANIFEST. Required for "
                    + "such a set; without it a replay fails at the second block of a chunk, on "
                    + "the parent's state root.")
    private boolean segbuildLlw;

    @CommandLine.Option(names = {"-fs", "--fallbackSet"},
            description = "A complete (RW) segbuild set to serve nodes a reduced chunk lacks, "
                    + "instead of failing. Every node served is written to --fallbackLog with the "
                    + "block, transaction and trie key that needed it, so one pass yields the whole "
                    + "set of nodes this client reads and the reduced set's producer did not.")
    private Path fallbackSet;

    @CommandLine.Option(names = {"-fl", "--fallbackLog"},
            description = "Where --fallbackSet writes what it served. Each worker gets its own "
                    + "file, suffixed with a number, because workers replay different chunks at once.")
    private Path fallbackLog;

    /** Numbers the per-worker fallback logs, since one file cannot take concurrent appends. */
    private final java.util.concurrent.atomic.AtomicInteger fallbackLogSeq =
            new java.util.concurrent.atomic.AtomicInteger();

    /** Set when a stop is asked for, by the stop file or by Ctrl-C. Read between blocks. */
    private final AtomicBoolean stopRequested = new AtomicBoolean();

    private final AtomicLong blocksDone = new AtomicLong();

    /** Distinct chunk/block/node triples a survey has written, so a repeat read is written once. */
    private final Set<String> gapsSeen = ConcurrentHashMap.newKeySet();

    private final AtomicLong gapsRecorded = new AtomicLong();
    private final AtomicLong gapsDropped = new AtomicLong();
    private final AtomicLong blocksUnexecutable = new AtomicLong();
    private final AtomicLong mismatches = new AtomicLong();

    @Nullable
    private PrintWriter gapWriter;

    /**
     * One entry per distinct chunk/key/node, however many blocks hit it.
     *
     * <p>The per-block file is the work list a repair consumes; this is the one a person reads. A
     * node a chunk lacks is read by every block in its range, so the per-block file says the same
     * thing sixty thousand times and the shape of the problem is only visible collapsed.
     */
    private final Map<String, long[]> gapSummary = new ConcurrentHashMap<>();

    private final Map<String, String> gapSummaryDetail = new ConcurrentHashMap<>();
    private final Map<String, WorkerStatus> active = new ConcurrentHashMap<>();
    private final List<String> findings = new CopyOnWriteArrayList<>();

    private final List<Thread> workers = new CopyOnWriteArrayList<>();

    /** The exit status this run earned, kept because picocli flattens every failure into 1. */
    private final AtomicInteger exitStatus = new AtomicInteger();

    @Nullable
    private volatile SegbuildWorkQueue queue;

    private String[] contextArgs = new String[0];
    private long totalBlocksInScope;
    private long startedAtMillis;

    public static void main(String[] args) {
        create(MethodHandles.lookup().lookupClass()).execute(args);
    }

    /**
     * Builds the context from the options rather than taking the default one.
     *
     * <p>The default context opens the node's databases for writing, and a replay must not: the
     * databases it reads are snapshots and archival artifacts, and writing to one would alter the
     * history being checked. This context is read-only, like the ones the workers build.
     *
     * <p>A dry run gets no context at all, because it opens no database.
     */
    @Override
    public void execute(String[] args, NodeStopper nodeStopper) {
        this.contextArgs = args.clone();
        preParseOptions(args);

        if (dryRun) {
            printInfo("ExecuteBlocksAuto started");
            int status = planOnly();
            printInfo("ExecuteBlocksAuto finished");
            nodeStopper.stop(status);
            return;
        }

        // picocli reports any non-zero result as a failure, and the lifecycle around it turns
        // every failure into exit 1. The distinction between "stopped early" and "found a
        // divergence" is the one a script running this for hours needs, so it is carried out here.
        execute(args, this::newReplayContext, status -> nodeStopper.stop(status == 0 ? 0 : exitStatus.get()));
    }

    private ReplayRskContext newReplayContext() {
        ReplayRskContext context = new ReplayRskContext(contextArgs, ReplayRskContext.TrieBackend.SEGBUILD,
                segbuildRoot(), false, segbuildFallback, true, segbuildLlw, 0);
        if (fallbackSet != null && fallbackLog != null) {
            Path own = fallbackLog.resolveSibling(
                    fallbackLog.getFileName() + "." + fallbackLogSeq.getAndIncrement());
            context.recordFallbackAgainst(fallbackSet, own);
        }
        return context;
    }

    @Nullable
    private Path segbuildRoot() {
        return segbuildDir == null ? null : Paths.get(segbuildDir);
    }

    /**
     * Reads the options before the context is built, because what the context must be depends on
     * them. A failure here is left for the real parse to report.
     */
    private void preParseOptions(String[] args) {
        try {
            new CommandLine(this).setUnmatchedArgumentsAllowed(true).parseArgs(args);
        } catch (RuntimeException e) {
            // Leave the fields at their defaults and let the normal parse report the problem.
        }
    }

    private int planOnly() {
        if (segbuildDir == null) {
            printError("--segbuildDir is required: it says where the chunk set is");
            return 1;
        }

        List<SegbuildWorkQueue.Job> jobs = buildJobs(null);
        if (jobs == null) {
            exitStatus.set(1);
            return 1;
        }

        describePlan(jobs);
        return 0;
    }

    @Override
    public Integer call() {
        BlockStore blockStore = ctx.getBlockStore();

        List<SegbuildWorkQueue.Job> jobs = buildJobs(blockStore);
        if (jobs == null) {
            exitStatus.set(1);
            return 1;
        }

        if (jobs.isEmpty()) {
            printInfo("Nothing to replay: every chunk in scope is already recorded as completed");
            return 0;
        }

        describePlan(jobs);

        // The context built for this tool holds the block store that decided the scope. The
        // workers do not share it -- a block store, an executor and a trie store each belong to
        // one thread -- so it is closed before they start rather than left open alongside them.
        // Closing it twice is harmless: the lifecycle around this tool closes it again at the end.
        ctx.close();

        int status = run(jobs);
        exitStatus.set(status);
        return status;
    }

    // -------------------------------------------------------------- planning

    /**
     * @return the work to do, or null if the options or the chunk set rule a run out
     */
    @Nullable
    private List<SegbuildWorkQueue.Job> buildJobs(@Nullable BlockStore blockStore) {
        Path root = Paths.get(segbuildDir);

        SegbuildChunkIndex index;
        try {
            index = SegbuildChunkIndex.read(root);
        } catch (RuntimeException e) {
            printError("Cannot read the segbuild set at {}: {}", root, e.getMessage());
            return null;
        }
        printInfo("Segbuild set: {}", index.summary());
        if (!index.isFromManifest()) {
            printInfo("No MANIFEST: a directory scan cannot tell a retired chunk from a live "
                    + "one, so an overlapping stale range would be replayed as if it were real");
        }

        // A reduced chunk carries only what its range imports, so the nodes its range writes
        // have to come from somewhere: `SegbuildLlwTrieStore`, behind --segbuildLlw. Without it
        // the replay fails at the second block of a chunk, on the parent's state root -- which
        // the previous block wrote. Say so once rather than leave it to be discovered.
        long reduced = index.getChunks().stream()
                .filter(c -> index.kindOf(c) != SegbuildChunkIndex.Kind.READ_WRITE)
                .count();
        if (reduced > 0) {
            printInfo("{} of {} chunks are reduced (reads only); they need --segbuildLlw, "
                    + "which keeps the nodes this replay writes -- a chunk omits them, and "
                    + "every block is re-seeded from the parent's state root, which the "
                    + "previous block wrote",
                    reduced, index.getChunks().size());
            if (!segbuildLlw) {
                printError("The set is reduced but --segbuildLlw was not given; every reduced "
                        + "chunk will fail at its second block");
            }
        }

        long from = fromBlockNumber == null ? index.getFirstBlock() : fromBlockNumber;
        long to = toBlockNumber == null ? index.getLastBlock() : toBlockNumber;

        if (blockStore != null) {
            long highest = blockStore.getMaxNumber();
            if (to > highest) {
                printInfo("The block store ends at {}, so the scope stops there rather than at {}",
                        highest, to);
                to = highest;
            }
        }

        if (from > to) {
            printError("Empty block range: {} to {}", from, to);
            return null;
        }

        if (sizeFactor <= 0) {
            printError("--sizeFactor must be positive, got {}", sizeFactor);
            return null;
        }

        Path doneDirectory = Paths.get(stateDir).resolve(DONE_DIRECTORY);

        List<SegbuildWorkQueue.Job> jobs = new ArrayList<>();
        long skipped = 0;

        for (SegbuildChunk chunk : index.getChunks()) {
            long chunkFrom = Math.max(from, chunk.getFirstBlock());
            long chunkTo = Math.min(to, chunk.getLastBlock());

            if (chunkFrom > chunkTo) {
                continue;
            }

            if (resume && isRecordedDone(doneDirectory, chunk, chunkFrom, chunkTo)) {
                skipped++;
                continue;
            }

            long diskBytes = directorySize(chunk.getSealedDirectory());
            jobs.add(new SegbuildWorkQueue.Job(chunk, chunkFrom, chunkTo, diskBytes,
                    estimateMemoryBytes(diskBytes)));
        }

        if (skipped > 0) {
            printInfo("Skipping {} chunk(s) already recorded as completed under {}", skipped, doneDirectory);
        }

        return jobs;
    }

    /**
     * What one worker holding this chunk is expected to cost.
     *
     * <p>Two terms, because the measured cost has two. The chunk itself is loaded into heap arenas
     * that come out slightly larger than the bytes on disk, and around that sits a fixed cost --
     * the worker's own block, receipt and state-root stores, their caches, and the objects a
     * replay materialises -- which does not shrink when the chunk does. Modelling the whole thing
     * as a multiple of the chunk size overestimates badly at the top end and would pin a
     * mean-sized chunk to one worker for no reason.
     *
     * <p>The defaults come from the per-worker footprints in {@code SEGBUILD.md}: about 2.0 GB on
     * a median chunk and 3.7 GB on a large one, which is a slope near 1.15 and an intercept near
     * 700 MB. They are defaults, not measurements of your machine; {@code --sizeFactor} and
     * {@code --overheadMb} exist because the right numbers are the ones you measure.
     */
    @VisibleForTesting
    long estimateMemoryBytes(long diskBytes) {
        return (long) (diskBytes * sizeFactor) + (overheadMb << 20);
    }

    private void describePlan(List<SegbuildWorkQueue.Job> jobs) {
        if (jobs.isEmpty()) {
            printInfo("Nothing to replay: no chunk in the set has blocks in scope that are not "
                    + "already recorded as completed");
            return;
        }

        long budget = budgetBytes();
        int workers = workerLimit();
        long blocks = jobs.stream().mapToLong(SegbuildWorkQueue.Job::getBlockCount).sum();
        long disk = jobs.stream().mapToLong(SegbuildWorkQueue.Job::getDiskBytes).sum();

        printInfo("Work: {} chunk(s), {} blocks, {} MB of chunk on disk",
                jobs.size(), blocks, disk >> 20);
        printInfo("Budget: {} MB across at most {} worker(s); estimate is {} x size + {} MB each",
                budget >> 20, workers, sizeFactor, overheadMb);

        List<SegbuildWorkQueue.Job> bySize = new ArrayList<>(jobs);
        bySize.sort(Comparator.comparingLong(SegbuildWorkQueue.Job::getMemoryBytes).reversed());

        long largest = bySize.get(0).getMemoryBytes();
        if (largest > budget) {
            printInfo("The largest chunk is estimated at {} MB, over the whole budget; it will run "
                    + "alone and may exceed it: {}", largest >> 20, bySize.get(0).getName());
        }

        if (!dryRun) {
            return;
        }

        printInfo("Dry run, in the order they would be admitted:");
        long committed = 0;
        int admitted = 0;
        for (SegbuildWorkQueue.Job job : bySize) {
            boolean fitsNow = admitted < workers && committed + job.getMemoryBytes() <= budget;
            if (fitsNow) {
                committed += job.getMemoryBytes();
                admitted++;
            }
            printInfo("  {} {} MB on disk, {} MB estimated, blocks {}..{}{}",
                    job.getName(), job.getDiskBytes() >> 20, job.getMemoryBytes() >> 20,
                    job.getFromBlock(), job.getToBlock(), fitsNow ? "  <- starts first" : "");
        }
        printInfo("{} worker(s) would start at once, holding {} MB of the {} MB budget",
                admitted, committed >> 20, budget >> 20);
    }

    private long budgetBytes() {
        if (maxMemoryMb != null) {
            return maxMemoryMb << 20;
        }

        long heap = Runtime.getRuntime().maxMemory();
        if (heap == Long.MAX_VALUE) {
            heap = DEFAULT_BUDGET_MB << 20;
        }

        long budget = heap - (reserveMb << 20);
        if (budget <= 0) {
            printInfo("A heap of {} MB leaves nothing after a {} MB reserve; using {} MB",
                    heap >> 20, reserveMb, DEFAULT_BUDGET_MB);
            return DEFAULT_BUDGET_MB << 20;
        }

        return budget;
    }

    private int workerLimit() {
        return maxWorkers == null ? Runtime.getRuntime().availableProcessors() : maxWorkers;
    }

    // --------------------------------------------------------------- running

    private int run(List<SegbuildWorkQueue.Job> jobs) {
        Path state = Paths.get(stateDir);
        try {
            Files.createDirectories(state.resolve(DONE_DIRECTORY));
        } catch (IOException e) {
            printError("Cannot create the state directory {}: {}", state, e.getMessage());
            return 1;
        }

        Path stopFile = state.resolve(STOP_FILE);
        if (Files.exists(stopFile)) {
            printError("The stop flag {} is already set; remove it before running", stopFile);
            return 1;
        }

        if (survey) {
            Path file = gapFile == null ? state.resolve("gaps.tsv") : Paths.get(gapFile);
            try {
                gapWriter = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND));
                gapWriter.printf("# survey of %s against %s, started %s%n", segbuildDir,
                        Paths.get(stateDir), new java.util.Date());
                gapWriter.printf("# block\tchunk\tkey\tnode\tstateRoot%n");
                gapWriter.flush();
            } catch (IOException e) {
                printError("Cannot open the gap file {}: {}", file, e.getMessage());
                return 1;
            }
            printInfo("Survey: recording what cannot be executed to {} and carrying on", file);
        }

        totalBlocksInScope = jobs.stream().mapToLong(SegbuildWorkQueue.Job::getBlockCount).sum();
        startedAtMillis = System.currentTimeMillis();

        SegbuildWorkQueue work = new SegbuildWorkQueue(jobs, budgetBytes(), workerLimit());
        this.queue = work;
        List<SegbuildWorkQueue.Job> failed = new CopyOnWriteArrayList<>();
        AtomicLong completedChunks = new AtomicLong();

        Thread watcher = startWatcher(work, stopFile);
        Thread stopper = new Thread(this::stopGracefully, "eba-shutdown");
        Runtime.getRuntime().addShutdownHook(stopper);

        for (int i = 0; i < workerLimit(); i++) {
            Thread worker = new Thread(() -> workerLoop(work, state, failed, completedChunks),
                    "eba-worker-" + i);
            workers.add(worker);
            worker.start();
        }

        for (Thread worker : workers) {
            try {
                worker.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                requestStop("the main thread was interrupted");
            }
        }

        watcher.interrupt();
        removeShutdownHook(stopper);

        if (gapWriter != null) {
            gapWriter.flush();
            gapWriter.close();
        }

        writeGapSummary(state);

        return report(jobs, completedChunks.get(), failed);
    }

    /**
     * Ends the run from the shutdown hook, and waits for the workers to come back.
     *
     * <p>A hook that only sets the flag would return at once and let the JVM kill the workers
     * mid-block, losing the record of every chunk that had finished. Ctrl-C on an eight-hour
     * replay has to leave something to resume from, so this waits -- bounded, because a hook that
     * never returns is worse than one that gives up.
     */
    private void stopGracefully() {
        requestStop("the process was asked to exit");

        for (Thread worker : workers) {
            try {
                worker.join(SHUTDOWN_GRACE_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void removeShutdownHook(Thread stopper) {
        try {
            Runtime.getRuntime().removeShutdownHook(stopper);
        } catch (IllegalStateException e) {
            // The JVM is already shutting down and is running the hook itself. Nothing to remove.
        }
    }

    /**
     * Watches the stop flag and logs progress. One thread does both because both are periodic and
     * neither is worth a thread of its own.
     */
    private Thread startWatcher(SegbuildWorkQueue queue, Path stopFile) {
        Thread watcher = new Thread(() -> {
            long period = Math.max(1, progressSeconds) * 1000L;
            long lastProgress = System.currentTimeMillis();

            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(Math.min(period, STOP_POLL_MILLIS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }

                if (Files.exists(stopFile)) {
                    requestStop("the stop flag " + stopFile + " was set");
                }

                long now = System.currentTimeMillis();
                if (now - lastProgress >= period) {
                    lastProgress = now;
                    logProgress(queue);
                }
            }
        }, "eba-watcher");
        watcher.setDaemon(true);
        watcher.start();
        return watcher;
    }

    private void logProgress(SegbuildWorkQueue queue) {
        long done = blocksDone.get();
        long elapsed = elapsedSeconds(startedAtMillis);
        double percent = totalBlocksInScope == 0 ? 100.0 : (100.0 * done) / totalBlocksInScope;
        long rate = done / elapsed;
        String eta = rate <= 0 ? "unknown"
                : formatDuration((totalBlocksInScope - done) / Math.max(1, rate));

        printInfo("Progress {}% -- {}/{} blocks, {} blocks/s, {} elapsed, ETA {}; "
                        + "{} worker(s) holding {} of {} MB, {} chunk(s) waiting",
                String.format("%.2f", percent), done, totalBlocksInScope, rate,
                formatDuration(elapsed), eta, queue.getRunning(),
                queue.getCommittedBytes() >> 20, queue.getBudgetBytes() >> 20, queue.getPending());

        for (WorkerStatus status : active.values()) {
            printInfo("  {} at block {} of {}..{} ({}%)", status.name, status.currentBlock,
                    status.fromBlock, status.toBlock, String.format("%.1f", status.percent()));
        }
    }

    /** Seconds since a start time, never zero, because the rates below divide by it. */
    private static long elapsedSeconds(long sinceMillis) {
        return Math.max(1, (System.currentTimeMillis() - sinceMillis) / 1000);
    }

    private static String formatDuration(long seconds) {
        return String.format("%dh%02dm%02ds", seconds / 3600, (seconds % 3600) / 60, seconds % 60);
    }

    /**
     * Ends the run at the next block boundary, from wherever the reason was noticed: the stop
     * flag, Ctrl-C, or a state root that did not match. Nothing further is handed out, and the
     * workers see the flag before their next block.
     */
    private void requestStop(String why) {
        if (stopRequested.compareAndSet(false, true)) {
            printInfo("Stopping: {}", why);
        }

        SegbuildWorkQueue work = queue;
        if (work != null) {
            work.stop();
        }
    }

    private void workerLoop(SegbuildWorkQueue queue, Path state,
                            List<SegbuildWorkQueue.Job> failed, AtomicLong completedChunks) {
        while (!stopRequested.get()) {
            Optional<SegbuildWorkQueue.Job> next;
            try {
                next = queue.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }

            if (next.isEmpty()) {
                return;
            }

            SegbuildWorkQueue.Job job = next.get();
            try {
                BlockRangeReplay.Result result = replayChunk(job);

                if (result.isCompleted() || result.getOutcome() == BlockRangeReplay.Outcome.SURVEYED) {
                    completedChunks.incrementAndGet();
                    recordDone(state, job, result);
                } else if (result.getOutcome() != BlockRangeReplay.Outcome.STOPPED) {
                    failed.add(job);
                    recordFinding(state, job, result);
                }
            } catch (RuntimeException e) {
                failed.add(job);
                printError("Chunk {} could not be replayed", job.getName(), e);
                recordFinding(state, job, null, "threw " + e.getClass().getSimpleName()
                        + ": " + e.getMessage());
            } finally {
                active.remove(job.getName());
                queue.release(job);
            }
        }
    }

    /**
     * Replays one chunk in this thread, in its own read-only context.
     *
     * <p>The context is per worker and not shared: a {@link SegbuildTrieStore} holds one chunk open
     * at a time, and a {@code BlockExecutor} is not built to be driven by several threads. Opening
     * the block store once per worker costs memory, which is what the overhead term in the estimate
     * is for.
     */
    private BlockRangeReplay.Result replayChunk(SegbuildWorkQueue.Job job) {
        WorkerStatus status = new WorkerStatus(job);
        active.put(job.getName(), status);

        long startedAt = System.currentTimeMillis();
        printInfo("Starting {} blocks {}..{} ({} MB on disk, {} MB estimated)",
                job.getName(), job.getFromBlock(), job.getToBlock(),
                job.getDiskBytes() >> 20, job.getMemoryBytes() >> 20);

        ReplayRskContext context = newReplayContext();

        try {
            BlockRangeReplay replay = new BlockRangeReplay(context.getBlockExecutor(),
                    context.getBlockStore(), context.getTrieStore(), context.getStateRootHandler());

            BlockRangeReplay.Result result = replay.replay(job.getFromBlock(), job.getToBlock(),
                    segbuildLlw, stopRequested::get, block -> {
                        status.currentBlock = block;
                        blocksDone.incrementAndGet();
                    },
                    survey ? (block, outcome, detail, miss) -> recordGap(job, block, outcome, detail, miss)
                            : null);

            long seconds = elapsedSeconds(startedAt);
            SegbuildTrieStore store = replay.getSegbuildStore();
            SegbuildResidentChunk chunk = store == null ? null : store.getResidentChunk();
            long heldMb = chunk == null ? 0 : chunk.heapBytes() >> 20;

            if (result.getOutcome() == BlockRangeReplay.Outcome.SURVEYED) {
                printInfo("Surveyed {}: {} in {} ({} blocks/s), chunk held {} MB "
                                + "against an estimate of {} MB",
                        job.getName(), result.getDetail(), formatDuration(seconds),
                        result.getBlocksExecuted() / seconds, heldMb, job.getMemoryBytes() >> 20);
            } else if (result.isCompleted()) {
                printInfo("Finished {}: {} blocks in {} ({} blocks/s), chunk held {} MB "
                                + "against an estimate of {} MB",
                        job.getName(), result.getBlocksExecuted(), formatDuration(seconds),
                        result.getBlocksExecuted() / seconds, heldMb, job.getMemoryBytes() >> 20);
            } else if (result.getOutcome() == BlockRangeReplay.Outcome.STOPPED) {
                printInfo("Stopped {} at block {}, after {} block(s); it will be replayed again "
                                + "in full, since only whole chunks are recorded",
                        job.getName(), result.getStoppedAt(), result.getBlocksExecuted());
            } else {
                printError("Chunk {} ended as {}: {}", job.getName(), result.getOutcome(),
                        result.getDetail());
                if (result.isConsensusFinding()) {
                    // A state root that does not match is the whole point of the run. Stop
                    // everything: the rest of the chain cannot make this finding less true, and a
                    // run that keeps going for hours buries it.
                    requestStop("a state root did not match at block " + result.getStoppedAt());
                }
            }

            return result;
        } finally {
            context.close();
        }
    }

    /**
     * Records one block a survey could not execute, and says whether to carry on.
     *
     * <p>Written as it happens rather than at the end: a survey of the whole chain runs for most
     * of a day, and a work list that only exists once the run finishes is a work list that a
     * power cut throws away.
     *
     * <p>Repeats are dropped. A node a chunk lacks is usually read by every block in its range, so
     * writing each read would turn a few thousand real gaps into millions of lines saying the same
     * thing. What the repair needs is each affected block once.
     */
    private boolean recordGap(SegbuildWorkQueue.Job job, long block, BlockRangeReplay.Outcome outcome,
                              String detail, @Nullable SegbuildTrieStore.SegbuildMissingNodeException miss) {
        blocksUnexecutable.incrementAndGet();

        if (outcome == BlockRangeReplay.Outcome.MISMATCH) {
            // Not a gap: the chunk served every node and the answer still disagreed with the
            // header. A survey carries on so one run sees them all, but this is the finding the
            // whole exercise exists to make, so it is counted and shouted about separately.
            mismatches.incrementAndGet();
            printError("STATE ROOT MISMATCH in {} at block {}: {}", job.getName(), block, detail);
        }

        String node = miss == null ? "-" : miss.getNodeHash();
        String stateRoot = miss == null ? "-" : miss.getStateRoot();
        String key = miss == null ? "-" : miss.getKey();

        String shape = job.getName() + "\t" + key + "\t" + node;
        gapSummary.compute(shape, (ignored, counts) -> counts == null
                ? new long[] {1, block, block}
                : new long[] {counts[0] + 1, Math.min(counts[1], block), Math.max(counts[2], block)});
        gapSummaryDetail.putIfAbsent(shape, outcome.name());

        if (!gapsSeen.add(job.getName() + "|" + block + "|" + node)) {
            return true;
        }

        if (gapsRecorded.get() >= maxGaps) {
            if (gapsDropped.incrementAndGet() == 1) {
                printError("Gap cap of {} reached; further gaps are counted but not written", maxGaps);
            }
            return true;
        }

        gapsRecorded.incrementAndGet();
        synchronized (this) {
            if (gapWriter != null) {
                gapWriter.printf("%d\t%s\t%s\t%s\t%s%n", block, job.getName(), key, node, stateRoot);
                gapWriter.flush();
            }
        }

        return true;
    }

    /** Writes the collapsed view of a survey: one row per chunk, key and node. */
    private void writeGapSummary(Path state) {
        if (!survey || gapSummary.isEmpty()) {
            return;
        }

        Path file = state.resolve("gaps-summary.tsv");
        try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8))) {
            out.printf("# distinct gaps, collapsed from the per-block work list%n");
            out.printf("# chunk\tkey\tnode\toutcome\tblocks\tfirstBlock\tlastBlock%n");
            gapSummary.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .forEach(e -> {
                        long[] c = e.getValue();
                        out.printf("%s\t%s\t%d\t%d\t%d%n", e.getKey(),
                                gapSummaryDetail.getOrDefault(e.getKey(), "?"), c[0], c[1], c[2]);
                    });
        } catch (IOException e) {
            printError("Cannot write the gap summary to {}: {}", file, e.getMessage());
            return;
        }

        printInfo("{} distinct gap(s) -- chunk, key and node -- summarised in {}",
                gapSummary.size(), file);
    }

    // ----------------------------------------------------------- run state

    /**
     * Records a chunk as done, with the range it covered. The range matters on resume: a run whose
     * scope was clipped to a short block store covered only part of its last chunk, and skipping
     * that chunk later would silently leave its tail unverified.
     */
    private void recordDone(Path state, SegbuildWorkQueue.Job job, BlockRangeReplay.Result result) {
        Path marker = state.resolve(DONE_DIRECTORY).resolve(job.getName());
        String line = String.format("%d %d %d%n", job.getFromBlock(), job.getToBlock(),
                result.getBlocksExecuted());
        try {
            Files.writeString(marker, line, StandardCharsets.UTF_8);
        } catch (IOException e) {
            printError("Cannot record {} as done at {}: {}", job.getName(), marker, e.getMessage());
        }
    }

    private boolean isRecordedDone(Path doneDirectory, SegbuildChunk chunk, long from, long to) {
        Path marker = doneDirectory.resolve(chunk.getDirectory().getFileName().toString());
        if (!Files.isRegularFile(marker)) {
            return false;
        }

        try {
            String[] parts = Files.readString(marker, StandardCharsets.UTF_8).trim().split("\\s+");
            if (parts.length < 2) {
                return false;
            }
            long doneFrom = Long.parseLong(parts[0]);
            long doneTo = Long.parseLong(parts[1]);
            return doneFrom <= from && doneTo >= to;
        } catch (IOException | NumberFormatException e) {
            printError("Ignoring an unreadable done marker at {}: {}", marker, e.getMessage());
            return false;
        }
    }

    private void recordFinding(Path state, SegbuildWorkQueue.Job job, BlockRangeReplay.Result result) {
        recordFinding(state, job, result, result.getDetail());
    }

    /**
     * Appends a finding to a file as well as the log. A replay of the whole chain produces tens of
     * thousands of log lines over many hours, and the one line that matters must not depend on the
     * terminal that was watching it still being there.
     */
    private void recordFinding(Path state, SegbuildWorkQueue.Job job,
                               @Nullable BlockRangeReplay.Result result, String detail) {
        String outcome = result == null ? "FAILED" : result.getOutcome().name();
        String line = String.format("%s %s blocks %d..%d: %s%n", outcome, job.getName(),
                job.getFromBlock(), job.getToBlock(), detail);

        findings.add(line.trim());

        Path file = state.resolve(FINDINGS_FILE);
        try {
            Files.writeString(file, line, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException e) {
            printError("Cannot write the finding to {}: {}", file, e.getMessage());
        }
    }

    private int report(List<SegbuildWorkQueue.Job> jobs, long completed,
                       List<SegbuildWorkQueue.Job> failed) {
        long seconds = elapsedSeconds(startedAtMillis);
        printInfo("Replayed {} of {} chunk(s), {} of {} blocks, in {}",
                completed, jobs.size(), blocksDone.get(), totalBlocksInScope, formatDuration(seconds));

        if (survey) {
            printInfo("Survey: {} block(s) could not be executed, {} distinct gap(s) recorded{}",
                    blocksUnexecutable.get(), gapsRecorded.get(),
                    gapsDropped.get() > 0 ? " (" + gapsDropped.get() + " dropped at the cap)" : "");
            printInfo("Work list for rustock's repair_segments: {}",
                    gapFile == null ? Paths.get(stateDir).resolve("gaps.tsv") : Paths.get(gapFile));

            if (mismatches.get() > 0) {
                printError("{} block(s) served every node they asked for and STILL disagreed with "
                        + "their header. Those are not gaps; they are consensus findings, and the "
                        + "gap file marks them with a '-' node.", mismatches.get());
                return 1;
            }

            if (!failed.isEmpty()) {
                printError("{} chunk(s) ended early even in survey mode:", failed.size());
                for (String finding : findings) {
                    printError("  {}", finding);
                }
                return 1;
            }

            return completed < jobs.size() ? 2 : 0;
        }

        if (!failed.isEmpty()) {
            printError("{} chunk(s) did not complete:", failed.size());
            for (String finding : findings) {
                printError("  {}", finding);
            }
            return 1;
        }

        if (completed < jobs.size()) {
            printInfo("Stopped before finishing. Nothing failed; rerun to continue where this "
                    + "left off, since completed chunks are recorded under {}", stateDir);
            return 2;
        }

        printInfo("Every block from every chunk in scope matched its header's state root");
        return 0;
    }

    /** How far one worker has got, for the progress line. */
    private static final class WorkerStatus {

        private final String name;
        private final long fromBlock;
        private final long toBlock;
        private volatile long currentBlock;

        private WorkerStatus(SegbuildWorkQueue.Job job) {
            this.name = job.getName();
            this.fromBlock = job.getFromBlock();
            this.toBlock = job.getToBlock();
            this.currentBlock = job.getFromBlock();
        }

        private double percent() {
            long span = toBlock - fromBlock + 1;
            return span <= 0 ? 100.0 : (100.0 * (currentBlock - fromBlock + 1)) / span;
        }
    }

    /** Bytes under a directory, following its whole tree. Metadata only: nothing is read. */
    @VisibleForTesting
    static long directorySize(Path directory) {
        try (Stream<Path> paths = Files.walk(directory)) {
            return paths.filter(Files::isRegularFile).mapToLong(path -> {
                try {
                    return Files.size(path);
                } catch (IOException e) {
                    return 0;
                }
            }).sum();
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot size " + directory, e);
        }
    }

    @VisibleForTesting
    void setContext(co.rsk.RskContext context) {
        this.ctx = context;
    }
}
