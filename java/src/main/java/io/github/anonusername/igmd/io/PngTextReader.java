package io.github.anonusername.igmd.io;

import java.util.Map;

/**
 * Library A/B seam (Phase 3): PNG text-chunk extraction backend.
 *
 * <p>Implementations must return a map in chunk order, keyed by the
 * <b>lowercased</b> chunk keyword (Pillow stores tEXt/iTXt keys lowercased in
 * {@code im.info}), with <b>raw, un-normalized</b> text values. Only the chunk
 * keywords that may carry generation metadata matter, but returning the full
 * text-chunk set is fine — the caller filters to PNG_METADATA_KEYS.
 */
public interface PngTextReader {
    Map<String, String> readTextChunks(byte[] pngData);
}
