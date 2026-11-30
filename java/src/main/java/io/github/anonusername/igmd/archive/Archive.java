package io.github.anonusername.igmd.archive;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;

/**
 * An opened CBZ/CBR archive. Mirrors the Python worker's usage:
 * {@code archive.namelist()} then {@code archive.read(name)} per member —
 * the archive stays open from its path (no whole-archive in-memory copy), and
 * members are parsed in memory via ImageGenerationMetadata.readMetadataBytes.
 */
public interface Archive extends Closeable {

    /** Member names, in archive order (Python namelist). */
    List<String> names() throws IOException;

    /** Read one member's bytes (Python archive.read). */
    byte[] read(String name) throws IOException;

    @Override
    void close() throws IOException;
}
