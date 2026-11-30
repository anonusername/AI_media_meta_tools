package io.github.anonusername.igmd.io;

import java.io.ByteArrayInputStream;
import java.util.LinkedHashMap;
import java.util.Map;

import com.drew.imaging.ImageMetadataReader;
import com.drew.metadata.Directory;
import com.drew.metadata.Metadata;
import com.drew.metadata.exif.ExifIFD0Directory;
import com.drew.metadata.exif.ExifSubIFDDirectory;

/**
 * A/B candidate (Phase 3): EXIF UserComment via metadata-extractor (2.x,
 * com.drew). Handles JPEG and WebP from raw bytes, format auto-detected.
 *
 * <p>{@code Directory.getObject(0x9286)} returns the <b>raw</b> tag bytes
 * (verified against the manual reader on the oracle samples: identical
 * "UNIcode\0\0"/"ASCII" prefix and trailing NULs), so the value flows through
 * the same {@link TextNormalizer#decodeUserComment} path.
 *
 * <p>IFD search order mirrors the manual reader: Exif sub-IFD → IFD0
 * (metadata-extractor has no dedicated ExifIFD1Directory; the corpus keeps
 * UserComment in the Exif sub-IFD or IFD0).
 */
public final class MetadataExtractorExifReader implements ExifUserCommentReader {

    private static final Map<Class<? extends Directory>, Boolean> PRIORITY = new LinkedHashMap<>();

    static {
        PRIORITY.put(ExifSubIFDDirectory.class, Boolean.TRUE);
        PRIORITY.put(ExifIFD0Directory.class, Boolean.TRUE);
    }

    @Override
    public byte[] readUserComment(byte[] imageData) {
        Metadata metadata;
        try {
            metadata = ImageMetadataReader.readMetadata(new ByteArrayInputStream(imageData));
        } catch (Exception e) {
            return null;
        }
        for (Class<? extends Directory> type : PRIORITY.keySet()) {
            for (Directory directory : metadata.getDirectories()) {
                if (type.isInstance(directory)) {
                    Object value = directory.getObject(0x9286);
                    if (value instanceof byte[] bytes && bytes.length > 0) {
                        return bytes;
                    }
                }
            }
        }
        return null;
    }
}
