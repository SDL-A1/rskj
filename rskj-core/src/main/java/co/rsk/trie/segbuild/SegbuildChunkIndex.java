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
package co.rsk.trie.segbuild;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The set of segbuild chunks under a root directory, indexed by the block ranges they cover.
 *
 * <p>Chunks tile the chain with no gaps and no overlaps, so at most one chunk covers any block.
 * Directories whose name is not exactly a chunk name are ignored, which is how a retained but
 * superseded chunk stays out of the set.
 */
public final class SegbuildChunkIndex {

    /**
     * What a chunk carries. The kinds are not interchangeable, and a reduced chunk read by a
     * replay that cannot retain its own writes fails partway through with a missing node --
     * which, without this, can only be reported as a damaged store.
     */
    public enum Kind {
        /** Every node the build read or wrote. Any replay can use it. */
        READ_WRITE,
        /** Reads only; the written nodes were dropped as derivable by re-execution. */
        READ_ONLY,
        /** Reads, plus a listing of written nodes and the block each may be dropped after. */
        READ_ONLY_WITH_LLW
    }

    private final List<SegbuildChunk> chunks;
    private final Map<Path, Kind> kinds;
    private final Map<Path, Integer> llwWindows;
    private final boolean fromManifest;
    private final List<String> undeclared;

    private SegbuildChunkIndex(List<SegbuildChunk> chunks, Map<Path, Kind> kinds,
                               Map<Path, Integer> llwWindows, boolean fromManifest,
                               List<String> undeclared) {
        this.chunks = chunks;
        this.kinds = kinds;
        this.llwWindows = llwWindows;
        this.fromManifest = fromManifest;
        this.undeclared = undeclared;
    }

    /** What {@code chunk} carries; {@link Kind#READ_WRITE} when nothing says otherwise. */
    public Kind kindOf(@Nonnull SegbuildChunk chunk) {
        return kinds.getOrDefault(chunk.getDirectory(), Kind.READ_WRITE);
    }

    /**
     * The window size a {@code R+LLW:<n>} chunk was listed with, if it says.
     *
     * <p>A replay holding a different number of blocks of its own writes misses nodes: the
     * listing and the window size are one fact.
     */
    public Optional<Integer> llwWindowOf(@Nonnull SegbuildChunk chunk) {
        return Optional.ofNullable(llwWindows.get(chunk.getDirectory()));
    }

    /** Whether the set came from {@code MANIFEST} rather than a directory scan. */
    public boolean isFromManifest() {
        return fromManifest;
    }

    /**
     * Chunk directories present on disk that {@code MANIFEST} does not list.
     *
     * <p>Not an error: a retired directory belongs here, and so does a chunk the builder has not
     * recorded yet. Nothing here distinguishes those, which is why they are reported rather than
     * guessed at. A reader that takes the manifest's word in silence is how a set drifts for days
     * without anyone noticing.
     */
    public List<String> getUndeclared() {
        return undeclared;
    }

    /** A line for the log, including the drift if there is any. */
    public String summary() {
        StringBuilder b = new StringBuilder();
        b.append(chunks.size()).append(" chunk(s) #").append(chunks.get(0).getFirstBlock())
                .append("..#").append(chunks.get(chunks.size() - 1).getLastBlock())
                .append(fromManifest ? ", from MANIFEST" : ", from a directory scan (no MANIFEST)");
        if (!undeclared.isEmpty()) {
            b.append("; ").append(undeclared.size())
                    .append(" directory(ies) on disk are not in MANIFEST and were NOT opened: ")
                    .append(String.join(" ", undeclared));
        }
        return b.toString();
    }

    /**
     * Scans {@code root} for chunk directories. Does not open any of them.
     *
     * @throws IllegalArgumentException if the root is not a directory, holds no chunks, or holds
     *                                  chunks whose ranges overlap
     */
    /**
     * The chunks of a set: {@code MANIFEST} when it exists, a directory scan when it does not.
     *
     * <p>{@code MANIFEST} is authoritative because retired and abandoned directories sit
     * alongside live ones and some of their ranges overlap real chunks, and a reader that opens
     * one of those for a covered block misses every node. Nothing read it, which is how the
     * drift below went unnoticed.
     *
     * <p>Neither source is trusted over the other in silence: the manifest decides what is
     * opened, and anything on disk it omits comes back in {@link #getUndeclared()}. On the node
     * where this was written the file listed 113 chunks covering to #9,475,793 while the
     * directory held 117 covering to #9,491,161, so switching to the manifest without reporting
     * would have quietly dropped four live chunks and 15,368 blocks.
     */
    public static SegbuildChunkIndex read(@Nonnull Path root) {
        if (!Files.isDirectory(root)) {
            throw new IllegalArgumentException("Segbuild root is not a directory: " + root);
        }
        Path manifest = root.resolve("MANIFEST");
        if (!Files.isRegularFile(manifest)) {
            return scan(root);
        }

        List<SegbuildChunk> declared = new ArrayList<>();
        Map<Path, Kind> kinds = new HashMap<>();
        Map<Path, Integer> windows = new HashMap<>();
        List<String> lines;
        try {
            lines = Files.readAllLines(manifest, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read " + manifest, e);
        }

        for (String raw : lines) {
            String line = raw.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String[] f = line.split("\\s+");
            if (f.length < 5) {
                continue;
            }
            final int index;
            final long first;
            final long last;
            try {
                index = Integer.parseInt(f[0]);
                first = Long.parseLong(f[1]);
                last = Long.parseLong(f[2]);
            } catch (NumberFormatException e) {
                continue;
            }
            Path dir = root.resolve(String.format("%03d-%d-%d", index, first, last));
            Optional<SegbuildChunk> chunk = SegbuildChunk.parse(dir);
            if (!chunk.isPresent()) {
                continue;
            }
            declared.add(chunk.get());
            // An absent kind means the set predates the column, and every such set carries its
            // writes.
            String kindField = f.length > 5 ? f[5].trim().toUpperCase(java.util.Locale.ROOT) : "RW";
            if ("R".equals(kindField)) {
                kinds.put(dir, Kind.READ_ONLY);
            } else if (kindField.startsWith("R+LLW") || "LLW".equals(kindField)) {
                kinds.put(dir, Kind.READ_ONLY_WITH_LLW);
                int colon = kindField.indexOf(':');
                if (colon >= 0) {
                    try {
                        windows.put(dir, Integer.parseInt(kindField.substring(colon + 1)));
                    } catch (NumberFormatException ignored) {
                        // A kind that cannot say its window is still a kind.
                    }
                }
            } else {
                kinds.put(dir, Kind.READ_WRITE);
            }
        }

        if (declared.isEmpty()) {
            throw new IllegalArgumentException("MANIFEST lists no chunks: " + manifest);
        }
        Collections.sort(declared);
        checkNoOverlap(declared);

        Set<Path> known = new LinkedHashSet<>();
        for (SegbuildChunk c : declared) {
            known.add(c.getDirectory());
        }
        List<String> undeclared = new ArrayList<>();
        try (Stream<Path> entries = Files.list(root)) {
            entries.filter(Files::isDirectory)
                    .filter(p -> SegbuildChunk.parse(p).isPresent())
                    .filter(p -> !known.contains(p))
                    .map(p -> p.getFileName().toString())
                    .sorted()
                    .forEach(undeclared::add);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot list segbuild root: " + root, e);
        }

        return new SegbuildChunkIndex(Collections.unmodifiableList(declared),
                Collections.unmodifiableMap(kinds), Collections.unmodifiableMap(windows),
                true, Collections.unmodifiableList(undeclared));
    }

    private static void checkNoOverlap(List<SegbuildChunk> sorted) {
        for (int i = 1; i < sorted.size(); i++) {
            SegbuildChunk previous = sorted.get(i - 1);
            SegbuildChunk current = sorted.get(i);
            if (current.getFirstBlock() <= previous.getLastBlock()) {
                throw new IllegalArgumentException(String.format(
                        "Segbuild chunks overlap: %s and %s", previous, current));
            }
        }
    }

    public static SegbuildChunkIndex scan(@Nonnull Path root) {
        if (!Files.isDirectory(root)) {
            throw new IllegalArgumentException("Segbuild root is not a directory: " + root);
        }

        List<SegbuildChunk> found = new ArrayList<>();
        try (Stream<Path> entries = Files.list(root)) {
            entries.filter(Files::isDirectory)
                    .map(SegbuildChunk::parse)
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    .forEach(found::add);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot list segbuild root: " + root, e);
        }

        if (found.isEmpty()) {
            throw new IllegalArgumentException("No segbuild chunks found under: " + root);
        }

        Collections.sort(found);
        checkNoOverlap(found);

        return new SegbuildChunkIndex(Collections.unmodifiableList(found),
                Collections.emptyMap(), Collections.emptyMap(), false, Collections.emptyList());
    }

    /**
     * The chunk covering {@code blockNumber}, or empty if no chunk does.
     */
    public Optional<SegbuildChunk> chunkFor(long blockNumber) {
        int low = 0;
        int high = chunks.size() - 1;

        while (low <= high) {
            int mid = (low + high) >>> 1;
            SegbuildChunk chunk = chunks.get(mid);

            if (chunk.covers(blockNumber)) {
                return Optional.of(chunk);
            }

            if (blockNumber < chunk.getFirstBlock()) {
                high = mid - 1;
            } else {
                low = mid + 1;
            }
        }

        return Optional.empty();
    }

    /**
     * The chunk covering {@code blockNumber}.
     *
     * @throws IllegalArgumentException if no chunk covers it
     */
    public SegbuildChunk requireChunkFor(long blockNumber) {
        return chunkFor(blockNumber).orElseThrow(() -> new IllegalArgumentException(String.format(
                "No segbuild chunk covers block %d (the set covers [%d..%d])",
                blockNumber, getFirstBlock(), getLastBlock())));
    }

    public List<SegbuildChunk> getChunks() {
        return chunks;
    }

    public int size() {
        return chunks.size();
    }

    public long getFirstBlock() {
        return chunks.get(0).getFirstBlock();
    }

    public long getLastBlock() {
        return chunks.get(chunks.size() - 1).getLastBlock();
    }
}
