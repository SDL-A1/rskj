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

import co.rsk.db.BlocksIndex;
import co.rsk.db.MapDBBlocksIndex;
import org.ethereum.db.IndexedBlockStore;
import org.mapdb.DB;
import org.mapdb.DBMaker;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

/**
 * Write the height to canonical-hash mapping to a flat file another program can read.
 *
 * <p>rskj keeps that mapping in a MapDB file under {@code blocks/index}: height to a list of
 * {@link IndexedBlockStore.BlockInfo}, of which at most one is on the main chain. MapDB is a Java
 * B-tree holding Java-serialised values, so nothing outside the JVM can read it -- which makes a
 * block database that is otherwise perfectly readable unusable to any other implementation, since
 * the blocks themselves are keyed by hash and there is no other way to get from a height to one.
 *
 * <p>Rather than reimplement MapDB, this exports what a reader actually needs. rskj owns the
 * format, so rskj writes it down.
 *
 * <h2>The format</h2>
 *
 * A 32-byte header, then one 32-byte hash per height, ascending and contiguous:
 *
 * <pre>
 *   0  8   magic "RSKJIDX1"
 *   8  8   first height, big-endian
 *  16  8   number of heights, big-endian
 *  24  8   reserved, zero
 *  32  ..  hash of height (first + i) at offset 32 + i * 32
 * </pre>
 *
 * A height with no main-chain block is written as 32 zero bytes, so the file stays a flat array
 * and a reader can seek rather than scan. At roughly 9.5 million blocks the whole file is about
 * 304 MB, against 4.6 GB for the MapDB index it is derived from.
 *
 * <p>Opened read-only: the index is not modified and not flushed.
 *
 * Usage: ExportBlocksIndex &lt;database-dir&gt; &lt;out-file&gt;
 */
public class ExportBlocksIndex {

    private static final byte[] MAGIC = "RSKJIDX2".getBytes(StandardCharsets.US_ASCII);
    private static final int HASH_LEN = 32;
    /** Cumulative difficulty, left-padded. A BigInteger in rskj; 32 bytes holds the chain's. */
    private static final int WORK_LEN = 32;
    private static final int RECORD_LEN = HASH_LEN + WORK_LEN;
    private static final int HEADER_LEN = 32;

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("usage: ExportBlocksIndex <database-dir> <out-file>");
            System.exit(1);
        }
        Path databaseDir = Paths.get(args[0]);
        Path out = Paths.get(args[1]);

        File indexFile = new File(databaseDir.toFile(), "blocks/index");
        if (!indexFile.isFile()) {
            System.err.println("No MapDB block index at " + indexFile);
            System.exit(1);
        }

        DB indexDB = DBMaker.fileDB(indexFile).readOnly().make();
        BlocksIndex index = new ReadOnlyBlocksIndex(new MapDBBlocksIndex(indexDB));

        if (index.isEmpty()) {
            System.err.println("The block index is empty");
            System.exit(1);
        }
        long from = index.getMinNumber();
        long to = index.getMaxNumber();
        long count = to - from + 1;
        System.out.printf("heights %d..%d (%d), writing %s%n", from, to, count, out);

        long written = 0;
        long gaps = 0;
        long forks = 0;
        byte[] zero = new byte[RECORD_LEN];

        try (OutputStream os = new BufferedOutputStream(Files.newOutputStream(out), 1 << 20)) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_LEN);
            header.put(MAGIC).putLong(from).putLong(count).putLong(0L);
            os.write(header.array());

            for (long n = from; n <= to; n++) {
                byte[] record = zero;
                List<IndexedBlockStore.BlockInfo> at = index.getBlocksByNumber(n);
                if (at != null && !at.isEmpty()) {
                    if (at.size() > 1) {
                        forks++;
                    }
                    for (IndexedBlockStore.BlockInfo bi : at) {
                        if (bi.isMainChain()) {
                            record = new byte[RECORD_LEN];
                            System.arraycopy(bi.getHash().getBytes(), 0, record, 0, HASH_LEN);
                            byte[] work = bi.getCummDifficulty().asBigInteger().toByteArray();
                            // toByteArray is two's complement and may carry a leading zero byte for
                            // sign; take the low WORK_LEN bytes and right-align them.
                            int take = Math.min(work.length, WORK_LEN);
                            System.arraycopy(work, work.length - take, record,
                                    RECORD_LEN - take, take);
                            break;
                        }
                    }
                }
                if (record == zero) {
                    gaps++;
                } else {
                    written++;
                }
                os.write(record, 0, RECORD_LEN);

                if ((n - from) % 1_000_000 == 0 && n > from) {
                    System.out.printf("  %d of %d%n", n - from, count);
                }
            }
        } finally {
            indexDB.close();
        }

        System.out.printf("%d canonical hash(es), %d height(s) with none, %d height(s) with a fork%n",
                written, gaps, forks);
        System.out.printf("%s is %d bytes%n", out, Files.size(out));
    }
}
