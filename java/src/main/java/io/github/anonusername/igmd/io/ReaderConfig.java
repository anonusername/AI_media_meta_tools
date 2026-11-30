package io.github.anonusername.igmd.io;

/**
 * Library A/B seam (Phase 3): picks the PNG / EXIF backend.
 *
 * <p>The defaults are the manual walkers (no image library on the hot path):
 * <pre>
 *   -Digmd.png=manual        # Phase 3: | twelvemonkeys
 *   -Digmd.exif=manual       # Phase 3: | metadata-extractor
 * </pre>
 * Unknown values fall back to manual, so the CLI and tests run with no
 * configuration. The Phase 3 A/B benchmark (docs/04-java-port.md) decides the
 * locked defaults; losers stay behind the seam.
 */
public final class ReaderConfig {

    public static PngTextReader pngTextReader() {
        return switch (prop("igmd.png", "manual")) {
            // TwelveMonkeys ships no PNG plugin (it delegates PNG to the JDK),
            // so the library candidate is the JDK ImageIO PNG reader.
            case "imageio" -> new ImageIoPngTextReader();
            default -> new ManualPngTextReader();
        };
    }

    public static ExifUserCommentReader exifUserCommentReader() {
        return switch (prop("igmd.exif", "manual")) {
            case "metadata-extractor" -> new MetadataExtractorExifReader();
            default -> new ManualExifReader();
        };
    }

    private static String prop(String key, String defaultValue) {
        return System.getProperty(key, defaultValue);
    }

    private ReaderConfig() {
    }
}
