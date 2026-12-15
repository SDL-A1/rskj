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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SegbuildChunkIndexManifestTest {

    /**
     * A chunk directory as {@link SegbuildChunk#parse} insists on seeing one: the name alone is
     * not enough, because a build or repair pass can leave an empty directory whose name parses
     * and taking that for a chunk would serve reads from a store with nothing in it.
     */
    private static void chunks(Path root, String... names) throws IOException {
        for (String n : names) {
            Files.createDirectories(root.resolve(n).resolve(SegbuildChunk.SEALED_DIRECTORY));
            Files.write(root.resolve(n).resolve(SegbuildChunk.SEGMENTS_MANIFEST),
                    "seq,start_block,bytes\n0,0,1\n".getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void manifest(Path root, String body) throws IOException {
        Files.write(root.resolve("MANIFEST"), body.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void withoutAManifestItStillScans(@TempDir Path root) throws IOException {
        chunks(root, "001-10-20", "002-21-30");

        SegbuildChunkIndex index = SegbuildChunkIndex.read(root);

        assertFalse(index.isFromManifest());
        assertEquals(2, index.getChunks().size());
        assertTrue(index.getUndeclared().isEmpty());
        assertEquals(SegbuildChunkIndex.Kind.READ_WRITE, index.kindOf(index.getChunks().get(0)));
    }

    /**
     * The live bug this was written for: the builder sealed four chunks and never rewrote
     * MANIFEST, so a reader that simply believed the file would have skipped 15,368 blocks
     * without a word. The manifest still decides what is opened -- a retired directory looks
     * identical from here -- but the difference has to reach whoever is watching.
     */
    @Test
    void aChunkMissingFromTheManifestIsReportedRatherThanOpenedOrIgnored(@TempDir Path root)
            throws IOException {
        chunks(root, "001-10-20", "002-21-30", "003-31-40");
        manifest(root, "# index first last bytes sealed\n001 10 20 100 yes\n002 21 30 200 yes\n");

        SegbuildChunkIndex index = SegbuildChunkIndex.read(root);

        assertTrue(index.isFromManifest());
        assertEquals(2, index.getChunks().size(), "the manifest decides what is opened");
        assertEquals(1, index.getUndeclared().size());
        assertEquals("003-31-40", index.getUndeclared().get(0));
        assertTrue(index.summary().contains("003-31-40"),
                "the drift must be in the line an operator reads: " + index.summary());
    }

    @Test
    void theKindColumnIsOptionalAndDefaultsToReadWrite(@TempDir Path root) throws IOException {
        chunks(root, "001-10-20", "002-21-30", "003-31-40");
        manifest(root, "001 10 20 100 yes\n002 21 30 200 yes R\n003 31 40 300 yes R+LLW:500\n");

        SegbuildChunkIndex index = SegbuildChunkIndex.read(root);

        assertEquals(SegbuildChunkIndex.Kind.READ_WRITE, index.kindOf(index.getChunks().get(0)),
                "an absent kind means the set predates the column");
        assertEquals(SegbuildChunkIndex.Kind.READ_ONLY, index.kindOf(index.getChunks().get(1)));
        assertEquals(SegbuildChunkIndex.Kind.READ_ONLY_WITH_LLW,
                index.kindOf(index.getChunks().get(2)));
    }

    /**
     * A replay holding a different number of blocks of its own writes than the listing was built
     * with misses nodes, so the window size travels with the chunk rather than the set.
     */
    @Test
    void theLlwWindowSizeIsCarriedPerChunk(@TempDir Path root) throws IOException {
        chunks(root, "001-10-20", "002-21-30", "003-31-40");
        manifest(root, "001 10 20 100 yes R+LLW:500\n002 21 30 200 yes R+LLW:200\n"
                + "003 31 40 300 yes R\n");

        SegbuildChunkIndex index = SegbuildChunkIndex.read(root);

        assertEquals(500, index.llwWindowOf(index.getChunks().get(0)).orElseThrow());
        assertEquals(200, index.llwWindowOf(index.getChunks().get(1)).orElseThrow(),
                "each chunk carries its own");
        assertFalse(index.llwWindowOf(index.getChunks().get(2)).isPresent(),
                "a plain reads-only chunk has no listing");
    }

    @Test
    void commentsAndMalformedLinesAreSkipped(@TempDir Path root) throws IOException {
        chunks(root, "001-10-20");
        manifest(root, "# a comment\n\n   \nnot a chunk line\n001 10 20 100 yes\n");

        assertEquals(1, SegbuildChunkIndex.read(root).getChunks().size());
    }

    @Test
    void chunksComeBackInBlockOrder(@TempDir Path root) throws IOException {
        chunks(root, "002-21-30", "001-10-20");
        manifest(root, "002 21 30 200 yes\n001 10 20 100 yes\n");

        SegbuildChunkIndex index = SegbuildChunkIndex.read(root);

        assertEquals(10, index.getChunks().get(0).getFirstBlock());
        assertEquals(21, index.getChunks().get(1).getFirstBlock());
    }
}
