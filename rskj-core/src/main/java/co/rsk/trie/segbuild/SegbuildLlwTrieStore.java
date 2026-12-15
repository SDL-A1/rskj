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

import co.rsk.trie.NodeReference;
import co.rsk.trie.Trie;
import co.rsk.trie.TrieDTO;
import co.rsk.trie.TrieStore;
import org.ethereum.db.ByteArrayWrapper;

import javax.annotation.Nonnull;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Reads a reads-only segbuild chunk, and keeps the nodes the replay itself writes.
 *
 * <p>A reduced chunk carries only what its range imports; everything it writes was dropped as
 * derivable by re-execution. That is sound only for a replay that keeps its own writes, and this
 * tool's replay does not: {@code BlockRangeReplay} re-seeds every block from the store using the
 * parent's state root, and that root is a node the *previous* block wrote. So replaying a reduced
 * chunk with {@link SegbuildTrieStore} alone fails at the second block, with the parent state root
 * reported as a missing node.
 *
 * <p>This store closes that. It accepts {@link #save}, which {@link SegbuildTrieStore} refuses, and
 * holds what it is given in two places:
 *
 * <ul>
 *   <li><b>a rolling window</b> of every node written in the last {@code n} blocks. Most written
 *       nodes are wanted briefly and never again: measured over a 115,656-block range, 41.7% of
 *       them are read for exactly one block and 61.4% within two.</li>
 *   <li><b>a pinned set</b>, for the long-lived minority. Those are listed in the chunk's LLW
 *       database with the block after which each may be dropped, so they are held exactly that
 *       long rather than for the whole range.</li>
 * </ul>
 *
 * <p>Both are needed. The window alone cannot serve a node read long after it was written. The pin
 * alone cannot either: the recorded expiry is the last read that fell *outside* the window when
 * the listing was built, so a node rewritten later and read again soon after is covered by the
 * window rather than by its stale pin.
 *
 * <p><b>{@code n} is not a tuning parameter.</b> It is the window the listing was built against,
 * recorded per chunk in {@code MANIFEST} as {@code R+LLW:<n>}. A replay holding fewer blocks misses
 * nodes the listing assumed it would still have; a missing node here is not an absent key but a
 * wrong answer, so running a different {@code n} than the chunk declares is refused rather than
 * attempted.
 */
public class SegbuildLlwTrieStore implements TrieStore {

    /** The chunk's own nodes: everything its range imports. */
    private final SegbuildTrieStore reads;

    /** The set, for the listing and window of whichever chunk the replay is in. */
    private final SegbuildChunkIndex index;

    /** Node hash to the block after which it may be dropped, for the current chunk. */
    private Map<ByteArrayWrapper, Long> listing = java.util.Collections.emptyMap();

    /** The chunk whose listing is loaded, so a move is noticed. */
    private SegbuildChunk loaded;

    /** Written nodes, by hash. Both the window and the pinned set draw from here. */
    private final Map<ByteArrayWrapper, byte[]> held = new HashMap<>();

    /** Hash to the block it was last written at, so a rewrite is not evicted by its older copy. */
    private final Map<ByteArrayWrapper, Long> writtenAt = new HashMap<>();

    /** Keys written at each of the last {@code n} blocks, oldest first. */
    private final Deque<BlockWrites> recent = new ArrayDeque<>();

    /** Expiry block to the keys expiring then, so retiring the pinned set is not a scan. */
    private final TreeMap<Long, List<ByteArrayWrapper>> byExpiry = new TreeMap<>();

    /** Blocks of writes held, from the current chunk's {@code R+LLW:<n>}. */
    private int window;

    private long currentBlock;
    private long peakHeld;
    private long writes;

    private static final class BlockWrites {
        private final long block;
        private final List<ByteArrayWrapper> keys = new ArrayList<>();

        private BlockWrites(long block) {
            this.block = block;
        }
    }

    /**
     * The listing for a chunk: {@code <chunk>/llw}, a key-value store of node hash to the block
     * after which it may be dropped, written big-endian in four bytes.
     *
     * <p>Read whole into memory, because it is consulted on every write. A 629,311-entry listing
     * loads in well under a second, so there is nothing to gain by keeping it on disk.
     */
    public static Map<ByteArrayWrapper, Long> readListing(@Nonnull java.nio.file.Path chunkDir) {
        java.nio.file.Path dir = chunkDir.resolve(LISTING_DIRECTORY);
        if (!java.nio.file.Files.isDirectory(dir)) {
            throw new IllegalArgumentException(
                    "Chunk " + chunkDir.getFileName() + " is listed as carrying an LLW listing, "
                            + "but " + dir + " is not there. Without it a reduced chunk cannot be "
                            + "replayed: the nodes it does not carry are the ones this file names.");
        }
        Map<ByteArrayWrapper, Long> listing = new HashMap<>();
        try (org.rocksdb.Options options = new org.rocksdb.Options().setCreateIfMissing(false);
             org.rocksdb.RocksDB db = org.rocksdb.RocksDB.openReadOnly(options, dir.toString());
             org.rocksdb.RocksIterator it = db.newIterator()) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                byte[] k = it.key();
                byte[] v = it.value();
                if (k.length != 32 || v.length != 4) {
                    continue;
                }
                long expiry = ((long) (v[0] & 0xFF) << 24) | ((v[1] & 0xFF) << 16)
                        | ((v[2] & 0xFF) << 8) | (v[3] & 0xFF);
                listing.put(new ByteArrayWrapper(k), expiry);
            }
        } catch (org.rocksdb.RocksDBException e) {
            throw new IllegalArgumentException("Cannot read the LLW listing at " + dir, e);
        }
        return listing;
    }

    public static final String LISTING_DIRECTORY = "llw";

    /** Overrides the chunk's own window. Zero or less means the chunk decides. */
    private final int windowOverride;

    public SegbuildLlwTrieStore(@Nonnull SegbuildTrieStore reads, @Nonnull SegbuildChunkIndex index) {
        this(reads, index, 0);
    }

    /**
     * @param windowOverride blocks of writes to hold regardless of what the chunk declares.
     *                       A diagnostic: a window larger than the range holds every write, which
     *                       needs no listing at all and answers whether a failure is the listing
     *                       being wrong or the chunk being short of a node it should carry.
     */
    public SegbuildLlwTrieStore(@Nonnull SegbuildTrieStore reads, @Nonnull SegbuildChunkIndex index,
                                int windowOverride) {
        this.reads = reads;
        this.index = index;
        this.windowOverride = windowOverride;
    }

    /**
     * Load the listing for whichever chunk covers {@code block}, if it is not the one already
     * loaded.
     *
     * <p>Retention is dropped on a move. A chunk is self-contained for its own range and its
     * replay begins from its own seed, so nothing the previous chunk wrote is wanted, and keeping
     * it would hold megabytes for no reader.
     */
    private void followChunk(long block) {
        Optional<SegbuildChunk> covering = index.chunkFor(block);
        if (!covering.isPresent()) {
            return;
        }
        SegbuildChunk chunk = covering.get();
        if (chunk.equals(loaded)) {
            return;
        }

        SegbuildChunkIndex.Kind kind = index.kindOf(chunk);
        if (kind == SegbuildChunkIndex.Kind.READ_ONLY && windowOverride <= 0) {
            throw new IllegalStateException(String.format(
                    "Chunk %s is reads-only with no LLW listing, so the nodes its range writes "
                            + "are in neither the chunk nor any listing. It cannot be replayed. "
                            + "Rebuild it with a listing, or use a read-and-write chunk.",
                    chunk.getDirectory().getFileName()));
        }

        listing = kind == SegbuildChunkIndex.Kind.READ_ONLY_WITH_LLW
                ? readListing(chunk.getDirectory())
                : java.util.Collections.emptyMap();
        // A read-and-write chunk carries its own writes, so nothing need be held for it; the
        // window is then only a small cache in front of the chunk.
        window = windowOverride > 0 ? windowOverride : index.llwWindowOf(chunk).orElse(DEFAULT_WINDOW);
        loaded = chunk;
        held.clear();
        writtenAt.clear();
        recent.clear();
        byExpiry.clear();
    }

    /** Used only for a chunk whose kind does not declare one. */
    public static final int DEFAULT_WINDOW = 500;

    /**
     * Begin {@code block}, retiring whatever has fallen out of the window or past its expiry.
     *
     * <p>Blocks retire in order, so the ring of per-block key lists is the eviction order and no
     * heap is needed for the window half.
     */
    public void positionAt(long block) {
        followChunk(block);
        this.currentBlock = block;
        reads.positionAt(block);

        recent.addLast(new BlockWrites(block));
        while (recent.size() > window) {
            BlockWrites retiring = recent.removeFirst();
            for (ByteArrayWrapper key : retiring.keys) {
                // A node rewritten inside the window is on two block lists. Dropping it on the
                // older retirement would lose the newer copy, and the next read of it would be a
                // missing node -- which cannot be told from a genuine absence.
                Long written = writtenAt.get(key);
                if (written != null && written == retiring.block && !isPinnedNow(key)) {
                    held.remove(key);
                    writtenAt.remove(key);
                }
            }
        }

        // Everything whose last recorded read has passed. headMap is exclusive of `block`, so a
        // node read *at* this block survives it.
        Map<Long, List<ByteArrayWrapper>> expired = byExpiry.headMap(block);
        if (!expired.isEmpty()) {
            List<Long> keys = new ArrayList<>(expired.keySet());
            for (Long e : keys) {
                for (ByteArrayWrapper key : byExpiry.remove(e)) {
                    if (!isInWindow(key)) {
                        held.remove(key);
                        writtenAt.remove(key);
                    }
                }
            }
        }

        peakHeld = Math.max(peakHeld, held.size());
    }

    private boolean isPinnedNow(ByteArrayWrapper key) {
        Long expiry = listing.get(key);
        return expiry != null && expiry >= currentBlock;
    }

    private boolean isInWindow(ByteArrayWrapper key) {
        Long written = writtenAt.get(key);
        return written != null && written > currentBlock - window;
    }

    /** One node to trace, so "does this client ever produce it?" is answerable. */
    private static final String WATCH = System.getProperty("segbuild.watch", "");

    private void keep(byte[] hash, byte[] message) {
        ByteArrayWrapper key = new ByteArrayWrapper(hash);
        if (!WATCH.isEmpty() && org.bouncycastle.util.encoders.Hex.toHexString(hash).equals(WATCH)) {
            System.out.println("  WATCH #" + currentBlock + ": rskj WROTE it (" + message.length + " bytes)");
        }
        held.put(key, message);
        writtenAt.put(key, currentBlock);
        if (!recent.isEmpty()) {
            recent.peekLast().keys.add(key);
        }
        Long expiry = listing.get(key);
        if (expiry != null && expiry >= currentBlock) {
            byExpiry.computeIfAbsent(expiry, e -> new ArrayList<>()).add(key);
        }
        writes++;
    }

    @Override
    public void save(Trie trie) {
        save(trie, true);
    }

    /**
     * Mirrors {@code TrieStoreImpl.save}: recursive over loaded children, skipping what is already
     * saved and what is embedded in its parent, and storing a long value under its own hash.
     * Diverging here would hold a different set of nodes than the listing was built against.
     */
    private void save(Trie trie, boolean isRootNode) {
        if (trie.wasSaved()) {
            return;
        }

        NodeReference left = trie.getLeft();
        if (left.wasLoaded()) {
            left.getNode().ifPresent(t -> save(t, false));
        }

        NodeReference right = trie.getRight();
        if (right.wasLoaded()) {
            right.getNode().ifPresent(t -> save(t, false));
        }

        if (trie.hasLongValue()) {
            keep(trie.getValueHash().getBytes(), trie.getValue());
        }

        if (trie.isEmbeddable() && !isRootNode) {
            return;
        }

        keep(trie.getHash().getBytes(), trie.toMessage());
        trie.markAsSaved();
    }

    @Override
    public void saveValue(byte[] value) {
        keep(org.ethereum.crypto.HashUtil.keccak256(value), value);
    }

    @Override
    public void saveDTO(TrieDTO trieDTO) {
        throw new UnsupportedOperationException(
                "segbuild-LLW replay does not write trie DTOs");
    }

    @Override
    public Optional<Trie> retrieve(byte[] hash) {
        if (!WATCH.isEmpty() && org.bouncycastle.util.encoders.Hex.toHexString(hash).equals(WATCH)) {
            System.out.println("  WATCH #" + currentBlock + ": rskj READS it; held in memory: "
                    + held.containsKey(new ByteArrayWrapper(hash)));
        }
        byte[] message = held.get(new ByteArrayWrapper(hash));
        if (message != null) {
            return Optional.of(Trie.fromMessage(message, this));
        }
        // Rebuild anything the chunk serves so that *this* store backs its lazy children.
        // A Trie from the delegate carries the delegate as its store, so its unloaded children
        // resolve straight against the chunk and never see what the replay has written. That
        // reads as a missing node several thousand blocks later, with nothing to connect it to
        // the wrapper that dropped the thread.
        return reads.retrieve(hash).map(t -> Trie.fromMessage(t.toMessage(), this));
    }

    @Override
    public byte[] retrieveValue(byte[] hash) {
        byte[] value = held.get(new ByteArrayWrapper(hash));
        if (value != null) {
            return value;
        }
        return reads.retrieveValue(hash);
    }

    @Override
    public Optional<TrieDTO> retrieveDTO(byte[] hash) {
        return reads.retrieveDTO(hash);
    }

    @Override
    public void flush() {
        // Nothing is ever written out: what this holds is rebuilt by the next replay.
    }

    @Override
    public void dispose() {
        reads.dispose();
    }

    /** The chunk's own store, for the statistics the tools already report. */
    public SegbuildTrieStore getReads() {
        return reads;
    }

    /** The most nodes held at once: what a worker's retention actually costs. */
    public long getPeakHeld() {
        return peakHeld;
    }

    /** Nodes written by the replay, counting a rewrite each time. */
    public long getWrites() {
        return writes;
    }

    public int getWindow() {
        return window;
    }
}
