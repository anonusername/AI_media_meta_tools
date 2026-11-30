package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.anonusername.igmd.io.ReaderConfig;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Entry point (1:1 port of the Python ImageGenerationMetadata):
 * {@link #readMetadata(Path)}, {@link #readMetadataBytes(byte[])} and
 * {@link #containsImageGenerationMetadata(Path)} — two entry points, one parse
 * core ({@link #parsePngInfo} / {@link #parseExifInfo}).
 *
 * <p>PNG text chunks and the EXIF UserComment are obtained through the
 * {@code io} seam ({@link ReaderConfig}) so Phase 3 can A/B the backends.
 */
public final class ImageGenerationMetadata {

    private static final byte[] PNG_MAGIC = {(byte) 0x89, 'P', 'N', 'G'};
    private static final byte[] JPEG_MAGIC = {(byte) 0xFF, (byte) 0xD8, (byte) 0xFF};
    private static final byte[] WEBP_MAGIC = {'R', 'I', 'F', 'F'};
    private static final byte[] WEBP_TYPE = {'W', 'E', 'B', 'P'};

    /**
     * Keys (lowercase) of PNG text chunks that may carry generation metadata.
     * "software"/"title"/"author" are context for format detection (e.g.
     * software="NovelAI" + description=prompt is NovelAI's bare PNG format).
     */
    private static final Set<String> PNG_METADATA_KEYS = Set.of(
        "parameters", "prompt", "workflow", "generation_data", "description",
        "comment", "software", "title", "author");

    public static FileType getFileType(Path filePath) throws IOException {
        byte[] header = new byte[12];
        try (InputStream in = Files.newInputStream(filePath)) {
            in.readNBytes(header, 0, 12);
        }
        return fileType(header);
    }

    static FileType fileType(byte[] header) {
        if (startsWith(header, PNG_MAGIC)) {
            return FileType.PNG;
        }
        if (startsWith(header, JPEG_MAGIC)) {
            return FileType.JPEG;
        }
        if (header.length >= 12 && startsWith(header, WEBP_MAGIC) && startsAt(header, 8, WEBP_TYPE)) {
            return FileType.WebP;
        }
        return FileType.Other;
    }

    public static FileParameters readMetadata(Path filePath) {
        FileType fileType = getFileTypeUnchecked(filePath);

        if (VerboseOutput.enabled) {
            System.out.println("Scanning " + filePath + "...");
        }

        FileParameters fileParameters;
        try {
            byte[] data = Files.readAllBytes(filePath);
            fileParameters = parseCore(data, fileType, filePath.toString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        try {
            fileParameters.fileSize = Files.size(filePath);
        } catch (IOException ignored) {
            // OSError in Python → leave null
        }
        return fileParameters;
    }

    /**
     * In-memory variant of readMetadata: parse the image bytes directly (no temp
     * file). Used by the archive workers so archive members never hit disk.
     */
    public static FileParameters readMetadataBytes(byte[] data) {
        byte[] header = Arrays.copyOf(data, Math.min(12, data.length));
        FileType fileType = fileType(header);

        FileParameters fileParameters = parseCore(data, fileType, null);
        fileParameters.fileSize = (long) data.length;
        return fileParameters;
    }

    /** Returns True if the file contains any image generation metadata. */
    public static boolean containsImageGenerationMetadata(Path filePath) {
        try {
            return readMetadata(filePath).hasMetadata();
        } catch (Exception e) {
            System.out.println("Error checking metadata for " + filePath + ": " + e);
            return false;
        }
    }

    private static FileType getFileTypeUnchecked(Path filePath) {
        try {
            return getFileType(filePath);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static FileParameters parseCore(byte[] data, FileType fileType, String path) {
        if (fileType == FileType.PNG) {
            return parsePngInfo(data, path);
        }
        if (fileType == FileType.JPEG || fileType == FileType.WebP) {
            byte[] rawComment = ReaderConfig.exifUserCommentReader().readUserComment(data);
            return parseExifInfo(rawComment, path);
        }
        return new FileParameters(path);
    }

    /**
     * PNG path: collect the text chunks (lowercased keys, normalized values),
     * detect the format, run the matching parser, then fall back to an A1111
     * parameter string in any text chunk, then to keeping the raw text.
     */
    static FileParameters parsePngInfo(byte[] data, String path) {
        FileParameters fileParameters = new FileParameters(path);

        Map<String, String> info = ReaderConfig.pngTextReader().readTextChunks(data);
        Map<String, String> chunks = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : info.entrySet()) {
            String value = entry.getValue();
            if (value != null && PNG_METADATA_KEYS.contains(entry.getKey())) {
                chunks.put(entry.getKey(), TextNormalizer.normalize(value));
            }
        }

        if (chunks.isEmpty()) {
            return fileParameters;
        }

        MetaFormat detected = MetadataFormatDetector.detect(chunks);
        fileParameters.format = detected.value();

        FileParameters parsed = null;
        if (detected == MetaFormat.NovelAI) {
            parsed = ComfyUIParser.parseNovelaiGenerationData(firstNonEmpty(chunks, "generation_data"));
            if (parsed == null) {
                parsed = NovelAIParser.parseApiJson(
                    firstNonEmpty(chunks, "comment"), chunks.get("description"));
            }
        } else if (detected == MetaFormat.ComfyUI) {
            parsed = ComfyUIParser.parseApiWorkflow(firstNonEmpty(chunks, "prompt", "workflow"));
            if (parsed == null) {
                parsed = ComfyUIParser.parseLegacyWorkflow(firstNonEmpty(chunks, "workflow", "prompt"));
            }
        } else if (detected == MetaFormat.SwarmUI) {
            parsed = SwarmUIParser.parse(firstNonEmpty(chunks, "parameters", "prompt"));
        }

        if (parsed == null) {
            // A1111/Civitai parameter string in any text chunk.
            for (String key : new String[]{"parameters", "prompt", "workflow", "description"}) {
                String value = chunks.get(key);
                if (value != null && !value.isEmpty() && MetadataFormatDetector.looksLikeA1111(value)) {
                    parsed = A1111Parser.parse(value, new FileParameters(fileParameters.path));
                    fileParameters.format = MetaFormat.A1111.value();
                    break;
                }
            }
        }

        if (parsed == null) {
            // Last resort: keep the raw text so detection matches the old
            // behaviour (any non-empty parameters/prompt chunk counts).
            for (String key : new String[]{"parameters", "prompt", "workflow"}) {
                String value = chunks.get(key);
                if (value != null && !value.isEmpty()) {
                    fileParameters.parameters = value;
                    break;
                }
            }
            return fileParameters;
        }

        fileParameters.copyFrom(parsed);
        return fileParameters;
    }

    /**
     * JPEG/WebP path: decode + normalize the EXIF UserComment, then dispatch:
     * ComfyUI API workflow JSON (incl. the AIR "resource-stack" graphs) →
     * SwarmUI JSON → A1111 parameter string → plain text (format Unknown).
     */
    static FileParameters parseExifInfo(byte[] rawComment, String path) {
        FileParameters fileParameters = new FileParameters(path);

        if (rawComment == null) {
            return fileParameters;
        }

        String text = TextNormalizer.normalize(TextNormalizer.decodeUserComment(rawComment));
        fileParameters.parameters = text;

        // Some exporters (e.g. Assists in Research) store a full ComfyUI
        // workflow — or SwarmUI JSON — in the EXIF UserComment instead of an
        // A1111 parameter string.
        if (TextNormalizer.pyLstrip(text).startsWith("{")) {
            JsonNode obj = ComfyUIParser.tryJson(text);
            if (ComfyUIParser.isObject(obj)) {
                if (firstValuesContainClassType(obj)) {
                    FileParameters parsed = ComfyUIParser.parseApiWorkflow(text);
                    if (parsed != null) {
                        fileParameters.copyFrom(parsed);
                        fileParameters.format = MetaFormat.ComfyUI.value();
                        return fileParameters;
                    }
                }
                if (obj.has("sui_image_params")) {
                    FileParameters parsed = SwarmUIParser.parse(text);
                    if (parsed != null) {
                        fileParameters.copyFrom(parsed);
                        fileParameters.format = MetaFormat.SwarmUI.value();
                        return fileParameters;
                    }
                }
            }
        }

        if (MetadataFormatDetector.looksLikeA1111(text)) {
            A1111Parser.parse(text, fileParameters);
            fileParameters.format = MetaFormat.A1111.value();
        } else {
            fileParameters.prompt = text;
            fileParameters.format = MetaFormat.Unknown.value();
        }
        return fileParameters;
    }

    private static boolean firstValuesContainClassType(JsonNode obj) {
        int i = 0;
        for (JsonNode value : obj) {
            if (i++ >= 100) {
                break;
            }
            if (value.isObject() && value.has("class_type")) {
                return true;
            }
        }
        return false;
    }

    /** Python {@code a or b or ...} over chunk values (empty/missing → next). */
    private static String firstNonEmpty(Map<String, String> chunks, String... keys) {
        for (String key : keys) {
            String value = chunks.get(key);
            if (value != null && !value.isEmpty()) {
                return value;
            }
        }
        return "";
    }

    private static boolean startsWith(byte[] data, byte[] magic) {
        if (data.length < magic.length) {
            return false;
        }
        for (int i = 0; i < magic.length; i++) {
            if (data[i] != magic[i]) {
                return false;
            }
        }
        return true;
    }

    private static boolean startsAt(byte[] data, int off, byte[] magic) {
        if (data.length < off + magic.length) {
            return false;
        }
        for (int i = 0; i < magic.length; i++) {
            if (data[off + i] != magic[i]) {
                return false;
            }
        }
        return true;
    }

    private ImageGenerationMetadata() {
    }
}
