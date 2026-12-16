package co.rsk.trie.segbuild;

import co.rsk.trie.Trie;
import co.rsk.trie.TrieDTO;
import co.rsk.trie.TrieReadContext;
import co.rsk.trie.TrieStore;
import org.ethereum.util.ByteUtil;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A fallback that serves what a reduced chunk could not, and writes down every node it served.
 *
 * <p>This exists to answer a question the reduced set cannot answer about itself: <em>which nodes
 * does this client read that the set's producer never touched?</em> A reduced chunk holds what its
 * producer read. Running a different implementation against it and failing on the first gap tells
 * you only where the first gap is. Serving the gap from a store that kept everything, and logging
 * it, turns one failure per run into the complete delta in a single pass.
 *
 * <p>The log is the product. Each line carries the block, the transaction if the read happened
 * inside one, the node hash and the trie key being walked, which is enough to say what kind of
 * state it is -- an account, a storage cell, a particular contract's configuration -- without
 * re-running anything.
 *
 * <h2>Why it positions itself</h2>
 *
 * {@link SegbuildTrieStore} holds one chunk open and is moved with {@link
 * SegbuildTrieStore#positionAt(long)} by whatever drives the replay. Nothing drives a fallback, so
 * this positions the inner store from {@link TrieReadContext#currentBlock()} on each read. That
 * call returns immediately when the chunk is already open, which it is for all but 117 reads of a
 * whole-set run.
 *
 * <h2>Thread safety</h2>
 *
 * Workers replay different chunks in parallel and share one log, so appends are synchronized. The
 * inner store is <em>not</em> shared: each worker is given its own, because a store that holds one
 * chunk open cannot serve two ranges at once.
 */
public class RecordingFallbackStore implements TrieStore {

    private final SegbuildTrieStore inner;
    private final BufferedWriter log;
    private final AtomicLong served = new AtomicLong();
    private final Object logLock = new Object();

    /** Records between flushes. Small enough that a killed run keeps nearly everything. */
    private static final long FLUSH_EVERY = 256;

    public RecordingFallbackStore(@Nonnull SegbuildTrieStore inner, @Nonnull Path logPath) {
        this.inner = inner;
        try {
            this.log = Files.newBufferedWriter(logPath, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot open the fallback log " + logPath, e);
        }
        // Last resort for a run that ends without disposing its stores.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            synchronized (logLock) {
                try {
                    log.flush();
                } catch (IOException ignored) {
                    // Exiting anyway; a partial log beats an exception in a shutdown hook.
                }
            }
        }));
    }

    public long getServedCount() {
        return served.get();
    }

    private void position() {
        Long block = TrieReadContext.currentBlock();
        if (block != null) {
            inner.positionAt(block);
        }
    }

    private void record(String kind, byte[] hash, int size) {
        served.incrementAndGet();
        Long block = TrieReadContext.currentBlock();
        String tx = TrieReadContext.currentTransaction();
        byte[] key = TrieReadContext.currentKey();
        String line = (block == null ? "-" : Long.toString(block))
                + '\t' + (tx == null ? "-" : tx)
                + '\t' + kind
                + '\t' + ByteUtil.toHexString(hash)
                + '\t' + size
                + '\t' + (key == null ? "-" : ByteUtil.toHexString(key))
                + '\n';
        synchronized (logLock) {
            try {
                log.write(line);
                // Flush periodically rather than only on dispose. A buffered writer that is never
                // disposed -- a worker that throws, a run that is stopped, a JVM that exits
                // without unwinding -- loses everything still in the buffer, and an empty log is
                // indistinguishable from "nothing was served". That exact mistake made a
                // successful run look like a failure to reproduce.
                if (served.get() % FLUSH_EVERY == 0) {
                    log.flush();
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot append to the fallback log", e);
            }
        }
    }

    @Override
    public Optional<Trie> retrieve(byte[] hash) {
        position();
        Optional<Trie> t = inner.retrieve(hash);
        record("node", hash, t.map(x -> x.toMessage().length).orElse(0));
        return t;
    }

    @Override
    public byte[] retrieveValue(byte[] hash) {
        position();
        byte[] v = inner.retrieveValue(hash);
        record("value", hash, v == null ? 0 : v.length);
        return v;
    }

    @Override
    public Optional<TrieDTO> retrieveDTO(byte[] hash) {
        position();
        Optional<TrieDTO> d = inner.retrieveDTO(hash);
        record("dto", hash, 0);
        return d;
    }

    @Override
    public void flush() {
        synchronized (logLock) {
            try {
                log.flush();
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot flush the fallback log", e);
            }
        }
    }

    @Override
    public void dispose() {
        synchronized (logLock) {
            try {
                log.flush();
                log.close();
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot close the fallback log", e);
            }
        }
        inner.dispose();
    }

    @Override
    public void save(Trie trie) {
        throw new UnsupportedOperationException("the recording fallback is read-only");
    }

    @Override
    public void saveValue(byte[] value) {
        throw new UnsupportedOperationException("the recording fallback is read-only");
    }

    @Override
    public void saveDTO(TrieDTO trieDTO) {
        throw new UnsupportedOperationException("the recording fallback is read-only");
    }
}
