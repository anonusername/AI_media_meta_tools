package io.github.anonusername.igmd.archive;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Opens a .cbz (zip) or .cbr (RAR) archive from its path.
 *
 * <p>RAR backend: junrar (A/B'd against Commons Compress in Phase 3 — the seam
 * is this class; swap the implementation here).
 */
public final class ArchiveReader {

    public static Archive open(Path path) throws IOException {
        String name = path.getFileName().toString().toLowerCase(java.util.Locale.ROOT);
        if (name.endsWith(".cbz")) {
            return new ZipArchive(path);
        }
        if (name.endsWith(".cbr")) {
            return new RarArchive(path);
        }
        throw new IOException("Unsupported archive type: " + path);
    }

    private ArchiveReader() {
    }
}
