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
import co.rsk.util.NodeStopper;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The automatic replay tool: what it plans, what it refuses, and -- where the databases are
 * present -- that it really does verify blocks and really does skip what it has already done.
 */
class ExecuteBlocksAutoTest {

    private static final Path SNAPSHOT =
            Paths.get(System.getProperty("replay.snapshot", "/mnt/import/paseo/rskj-snapshot"));
    private static final Path SEGBUILD =
            Paths.get(System.getProperty("replay.segbuild", "/srv/segbuild-ro"));

    /** The smallest chunk in the real set, whole: 65 blocks over 2 MB of trie. */
    private static final long SMALL_CHUNK_FROM = 9229944;
    private static final long SMALL_CHUNK_TO = 9230008;
    private static final String SMALL_CHUNK = "096-9229944-9230008";

    /** A chunk known to be missing the Bridge federation-format path from its very first block. */
    private static final String BROKEN_CHUNK = "901-387855-456476";

    @TempDir
    private Path work;

    private int run(String... args) {
        int[] code = {-1};
        NodeStopper stopper = status -> code[0] = status;
        new ExecuteBlocksAuto().execute(args, stopper);
        return code[0];
    }

    // ------------------------------------------------------- without databases

    /** A dry run opens no database, so it works against a tree of empty chunks. */
    @Test
    void planningNeedsNothingButTheChunkDirectories() throws IOException {
        Path root = fakeChunkSet();

        assertEquals(0, run("--dryRun", "--segbuildDir", root.toString(),
                "--stateDir", work.resolve("state").toString()));
    }

    /** Planning a run with nothing left to do says so, rather than tripping over an empty list. */
    @Test
    void planningWithEverythingAlreadyDoneSaysSo() throws IOException {
        Path root = fakeChunkSet();
        Path state = work.resolve("all-done");
        Files.createDirectories(state.resolve("done"));
        Files.writeString(state.resolve("done").resolve("001-1-1000"), "1 1000 1000\n");
        Files.writeString(state.resolve("done").resolve("002-1001-2000"), "1001 2000 1000\n");
        Files.writeString(state.resolve("done").resolve("003-2001-3000"), "2001 3000 1000\n");

        assertEquals(0, run("--dryRun", "--segbuildDir", root.toString(),
                "--stateDir", state.toString()));
    }

    @Test
    void planningWithoutASegbuildDirectoryIsRefused() {
        assertEquals(1, run("--dryRun"));
    }

    @Test
    void refusesASegbuildDirectoryThatHoldsNoChunks() throws IOException {
        Path empty = Files.createDirectory(work.resolve("empty"));

        assertEquals(1, run("--dryRun", "--segbuildDir", empty.toString()));
    }

    @Test
    void refusesAnEmptyBlockRange() throws IOException {
        Path root = fakeChunkSet();

        assertEquals(1, run("--dryRun", "--segbuildDir", root.toString(),
                "--fromBlock", "5000", "--toBlock", "4000"));
    }

    /**
     * The estimate is a slope and an intercept, not a multiple: a 2 MB chunk and a 2 GB chunk are
     * both charged the per-worker overhead, which is what stops the small ones from being
     * scheduled as though they were free.
     */
    @Test
    void chargesEveryWorkerTheFixedOverheadAsWellAsTheChunk() throws IOException {
        ExecuteBlocksAuto tool = new ExecuteBlocksAuto();
        Path root = fakeChunkSet();
        // Parsing is how the options reach the fields; nothing is opened by it.
        new picocli.CommandLine(tool).setUnmatchedArgumentsAllowed(true)
                .parseArgs("--segbuildDir", root.toString(), "--overheadMb", "700", "--sizeFactor", "1.15");

        assertEquals(700L << 20, tool.estimateMemoryBytes(0), "a chunk of nothing still costs a worker");
        assertEquals((long) ((1L << 30) * 1.15) + (700L << 20), tool.estimateMemoryBytes(1L << 30));
    }

    @Test
    void sizesADirectoryFromItsFiles() throws IOException {
        Path directory = Files.createDirectories(work.resolve("sized/deeper"));
        Files.write(directory.resolve("a"), new byte[1000]);
        Files.write(work.resolve("sized").resolve("b"), new byte[24]);

        assertEquals(1024, ExecuteBlocksAuto.directorySize(work.resolve("sized")));
    }

    // ---------------------------------------------------------- with databases

    private static void assumeDatabases() {
        Assumptions.assumeTrue(Files.isDirectory(SNAPSHOT), "no snapshot at " + SNAPSHOT);
        Assumptions.assumeTrue(Files.isDirectory(SEGBUILD.resolve(SMALL_CHUNK)),
                "no chunk " + SMALL_CHUNK + " under " + SEGBUILD);
    }

    private int replaySmallChunk(Path stateDir, String... extra) {
        List<String> args = new ArrayList<>(List.of(
                "--segbuildDir", SEGBUILD.toString(),
                "--fromBlock", Long.toString(SMALL_CHUNK_FROM),
                "--toBlock", Long.toString(SMALL_CHUNK_TO),
                "--stateDir", stateDir.toString(),
                "--maxWorkers", "2",
                "--maxMemoryMb", "2048",
                "--overheadMb", "16",
                "--progressSeconds", "5",
                "-Xdatabase.dir=" + SNAPSHOT,
                "--main"));
        args.addAll(List.of(extra));
        return run(args.toArray(new String[0]));
    }

    /** The point of the tool: every state root in the range still matches its header. */
    @Test
    void replaysARealChunkAndRecordsItAsDone() {
        assumeDatabases();
        Path state = work.resolve("run");

        assertEquals(0, replaySmallChunk(state), "every state root should have matched");

        Path marker = state.resolve("done").resolve(SMALL_CHUNK);
        assertTrue(Files.isRegularFile(marker), "the chunk should be recorded as done at " + marker);
        assertFalse(Files.exists(state.resolve("findings.log")), "nothing should have been found");
    }

    /** And having done it, it does not do it again. */
    @Test
    void skipsWhatAnEarlierRunAlreadyCompleted() throws IOException {
        assumeDatabases();
        Path state = work.resolve("resume");
        Files.createDirectories(state.resolve("done"));
        // A marker covering the range, written as a completed run would write it.
        Files.writeString(state.resolve("done").resolve(SMALL_CHUNK),
                SMALL_CHUNK_FROM + " " + SMALL_CHUNK_TO + " 65\n", StandardCharsets.UTF_8);

        long before = System.currentTimeMillis();
        assertEquals(0, replaySmallChunk(state));
        long elapsed = System.currentTimeMillis() - before;

        assertTrue(elapsed < 30_000, "skipping should not have replayed anything, took " + elapsed + " ms");
    }

    /**
     * A marker that covers less than the range being asked for is not a reason to skip. This is
     * the case where an earlier run's scope was clipped to a short block store: skipping on the
     * name alone would leave the chunk's tail silently unverified.
     */
    @Test
    void doesNotSkipAChunkWhoseRecordedRangeFallsShort() throws IOException {
        assumeDatabases();
        Path state = work.resolve("partial");
        Files.createDirectories(state.resolve("done"));
        Files.writeString(state.resolve("done").resolve(SMALL_CHUNK),
                SMALL_CHUNK_FROM + " " + (SMALL_CHUNK_TO - 10) + " 55\n", StandardCharsets.UTF_8);

        assertEquals(0, replaySmallChunk(state));

        String marker = Files.readString(state.resolve("done").resolve(SMALL_CHUNK));
        assertTrue(marker.startsWith(SMALL_CHUNK_FROM + " " + SMALL_CHUNK_TO),
                "the whole range should have been replayed and recorded, got: " + marker);
    }

    /**
     * The same guarantee {@link ExecuteBlocks} gives: a replay reads history, it does not alter
     * it. Both databases must be untouched afterwards -- same entries, same sizes, same
     * modification times -- including by the context this tool opens for itself to decide the
     * scope, which is the one that would be opened for writing if nobody had said otherwise.
     */
    @Test
    void writesNothingToEitherDatabase() throws IOException {
        assumeDatabases();

        List<String> snapshotBefore = manifest(SNAPSHOT);
        List<String> segbuildBefore = manifest(SEGBUILD.resolve(SMALL_CHUNK));

        assertEquals(0, replaySmallChunk(work.resolve("readonly")));

        assertEquals(snapshotBefore, manifest(SNAPSHOT), "the snapshot was modified by a replay");
        assertEquals(segbuildBefore, manifest(SEGBUILD.resolve(SMALL_CHUNK)),
                "segbuild was modified by a replay");
    }

    private static List<String> manifest(Path root) throws IOException {
        try (java.util.stream.Stream<Path> paths = Files.walk(root)) {
            return paths.sorted().map(path -> {
                try {
                    return path + "|" + (Files.isDirectory(path) ? "dir" : Files.size(path))
                            + "|" + Files.getLastModifiedTime(path).toMillis();
                } catch (IOException e) {
                    return path + "|unreadable";
                }
            }).collect(java.util.stream.Collectors.toList());
        }
    }

    /**
     * A survey does not stop at the first node a chunk cannot serve: it records it and carries on,
     * so one pass enumerates the whole gap rather than its first element.
     *
     * <p>Run against chunk 901, which is known to lack the Bridge's {@code
     * newFederationFormatVersion} path -- rustock derives that value from activation heights and
     * never reads the cell, so nothing on its path was captured. A verification run ends at block
     * 387,855; a survey must get past it and write a work list.
     */
    @Test
    void aSurveyEnumeratesGapsInsteadOfStoppingAtTheFirst() throws IOException {
        assumeDatabases();
        Assumptions.assumeTrue(Files.isDirectory(SEGBUILD.resolve(BROKEN_CHUNK)),
                "no chunk " + BROKEN_CHUNK + " under " + SEGBUILD);

        Path state = work.resolve("survey");
        List<String> args = new ArrayList<>(List.of(
                "--segbuildDir", SEGBUILD.toString(),
                "--fromBlock", "387855", "--toBlock", "387954",
                "--stateDir", state.toString(),
                "--survey",
                "--maxWorkers", "1", "--maxMemoryMb", "2048", "--overheadMb", "16",
                "-Xdatabase.dir=" + SNAPSHOT, "--main"));

        int status = run(args.toArray(new String[0]));

        Path gaps = state.resolve("gaps.tsv");
        assertTrue(Files.isRegularFile(gaps), "a survey should have written " + gaps);

        List<String> rows = Files.readAllLines(gaps).stream()
                .filter(line -> !line.startsWith("#") && !line.isBlank())
                .collect(java.util.stream.Collectors.toList());

        assertTrue(rows.size() > 1,
                "a survey should record more than the one block a verification run stops at, got: " + rows);

        for (String row : rows) {
            String[] columns = row.split("\t");
            assertTrue(columns.length >= 2, "every row needs block and chunk columns: " + row);
            assertEquals(BROKEN_CHUNK, columns[1], "second column is the chunk directory name");
            assertTrue(Long.parseLong(columns[0]) >= 387855, "first column is a block number: " + row);
        }

        assertEquals(0, status, "gaps are not a failure of the survey itself");
    }

    /** A stop flag left over from a previous run would stop the next one before it began. */
    @Test
    void refusesToStartWithTheStopFlagAlreadySet() throws IOException {
        assumeDatabases();
        Path state = work.resolve("stopped");
        Files.createDirectories(state);
        Files.writeString(state.resolve("STOP"), "");

        assertEquals(1, replaySmallChunk(state));
    }

    // ------------------------------------------------------------- fixtures

    /** Chunk directories that parse and are sized, but hold no trie. Enough to plan against. */
    private Path fakeChunkSet() throws IOException {
        Path root = Files.createDirectories(work.resolve("chunks"));

        long[][] ranges = {{1, 1000}, {1001, 2000}, {2001, 3000}};
        for (int i = 0; i < ranges.length; i++) {
            Path chunk = root.resolve(String.format("%03d-%d-%d", i + 1, ranges[i][0], ranges[i][1]));
            Path sealed = Files.createDirectories(chunk.resolve(SegbuildChunk.SEALED_DIRECTORY));
            Files.write(sealed.resolve("000001.sst"), new byte[(i + 1) * 4096]);
            Files.writeString(chunk.resolve(SegbuildChunk.SEGMENTS_MANIFEST), "");
        }

        return root;
    }
}
