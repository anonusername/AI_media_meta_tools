package io.github.anonusername.igmd.io;

/**
 * Library A/B seam (Phase 3): EXIF UserComment extraction backend.
 *
 * <p>Given the raw image bytes (JPEG or WebP), returns the <b>raw</b>
 * UserComment bytes (tag 0x9286) with any trailing NULs intact, or null when
 * no IFD carries one. The IFD search order is fixed by the format
 * conventions of the corpus: Exif sub-IFD → IFD1 → IFD0
 * (see docs/reference-metadata-format-quirks.md).
 */
public interface ExifUserCommentReader {
    byte[] readUserComment(byte[] imageData);
}
