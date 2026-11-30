package io.github.anonusername.igmd;

import io.github.anonusername.igmd.io.ManualExifReader;
import io.github.anonusername.igmd.io.ManualPngTextReader;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Direct parser checks for behaviors the pipeline parse hides — mirrors
 * check_direct_parsers() in python/scan_for_metadata/test_samples.py:
 *
 * <ol>
 *   <li>legacy lightgraph: positive/negative resolved via KSampler input LINKS</li>
 *   <li>AIR resource-stack: EXIF UserComment with a TRUNCATED JSON tail (salvage)</li>
 *   <li>NovelAI bare compact: comment JSON has no "prompt" → description fallback</li>
 *   <li>mojibake round-trip: byte-swap corrupt, fix must restore exactly</li>
 * </ol>
 */
class ParserUnitTest {

    private static Path sample(String name) {
        return Paths.get(System.getProperty("igmd.testdata", "../testdata"))
            .toAbsolutePath()
            .normalize()
            .resolve("samples")
            .resolve(name);
    }

    @Test
    @DisplayName("legacy workflow: prompts resolved via KSampler input links")
    void legacyWorkflowResolvesPromptsViaLinks() throws Exception {
        byte[] data = Files.readAllBytes(sample("comfyui_legacy_png.png"));
        Map<String, String> info = new ManualPngTextReader().readTextChunks(data);
        assertNotNull(info.get("workflow"), "no workflow chunk readable");

        FileParameters legacy = ComfyUIParser.parseLegacyWorkflow(info.get("workflow"));
        assertNotNull(legacy, "parseLegacyWorkflow returned null on comfyui_legacy_png.png");
        assertNotNull(legacy.prompt);
        assertNotNull(legacy.negativePrompt);
        assert !legacy.prompt.isEmpty() && !legacy.negativePrompt.isEmpty();

        FileParameters pipeline = ImageGenerationMetadata.readMetadata(sample("comfyui_legacy_png.png"));
        assertEquals(legacy.prompt, pipeline.prompt,
            "legacy prompt differs from pipeline parse (link resolution picked the wrong node?)");
    }

    @Test
    @DisplayName("resource-stack JPEG: truncated-tail salvage recovers the seed")
    void resourceStackTruncatedTailSalvage() throws Exception {
        byte[] data = Files.readAllBytes(sample("comfyui_resourcestack_jpeg.jpg"));
        byte[] raw = new ManualExifReader().readUserComment(data);
        assertNotNull(raw, "no EXIF UserComment found in sample");

        String text = TextNormalizer.normalize(TextNormalizer.decodeUserComment(raw));
        FileParameters salvaged = ComfyUIParser.parseApiWorkflow(text);
        assertNotNull(salvaged, "truncated-tail salvage failed to parse the workflow");
        assertEquals(658134502L, salvaged.seed, "salvaged seed mismatch");
    }

    @Test
    @DisplayName("NovelAI bare compact: prompt falls back to the description chunk")
    void novelaiBareCompactDescriptionFallback() throws Exception {
        byte[] data = Files.readAllBytes(sample("novelai_bare_compact.png"));
        Map<String, String> info = new ManualPngTextReader().readTextChunks(data);
        assertNotNull(info.get("comment"), "no comment chunk readable");
        String description = info.get("description");
        assertNotNull(description, "no description chunk readable");

        FileParameters bare = NovelAIParser.parseApiJson(info.get("comment"), description);
        assertNotNull(bare, "parseApiJson returned null on the bare compact JSON");
        assertEquals(description, bare.prompt, "description fallback not used");
    }

    @Test
    @DisplayName("iTXt with empty language tag is parsed (Java-only regression)")
    void itxtEmptyLanguageTag() {
        // Minimal PNG: IHDR + iTXt("Comment", uncompressed, EMPTY language tag, empty translated
        // keyword) + IEND. Mirrors the bulk-corpus NovelAI-via-iTXt PNGs that the Phase 3 A/B
        // caught (manual walker off-by-one: 21,504 vs 21,508). Not in the Python oracle because
        // PIL handles iTXt natively; this guards the Java manual reader.
        java.io.ByteArrayOutputStream png = new java.io.ByteArrayOutputStream();
        png.writeBytes(new byte[]{(byte) 0x89, 'P', 'N', 'G', (byte) 0x0D, (byte) 0x0A, (byte) 0x1A, (byte) 0x0A});
        byte[] ihdr = new byte[]{0, 0, 0, 1, 0, 0, 0, 1, 8, 6, 0, 0, 0};
        writeChunk(png, "IHDR", ihdr);
        java.io.ByteArrayOutputStream d = new java.io.ByteArrayOutputStream();
        d.writeBytes("Comment".getBytes(StandardCharsets.ISO_8859_1));
        d.write(0);   // keyword terminator
        d.write(0);   // compression flag (uncompressed)
        d.write(0);   // compression method
        d.write(0);   // language tag: EMPTY
        d.write(0);   // translated keyword: EMPTY
        d.writeBytes("hello world".getBytes(StandardCharsets.UTF_8));
        writeChunk(png, "iTXt", d.toByteArray());
        writeChunk(png, "IEND", new byte[0]);

        Map<String, String> info = new ManualPngTextReader().readTextChunks(png.toByteArray());
        assertEquals("hello world", info.get("comment"), "iTXt with empty language tag not parsed");
    }

    private static void writeChunk(java.io.ByteArrayOutputStream png, String type, byte[] data) {
        png.write((data.length >>> 24) & 0xFF);
        png.write((data.length >>> 16) & 0xFF);
        png.write((data.length >>> 8) & 0xFF);
        png.write(data.length & 0xFF);
        png.writeBytes(type.getBytes(StandardCharsets.US_ASCII));
        png.writeBytes(data);
        png.writeBytes(new byte[]{0, 0, 0, 0});  // CRC unvalidated by the reader
    }

    @Test
    @DisplayName("mojibake round-trip: byte-swap corruption is restored exactly")
    void mojibakeRoundTrip() {
        String original = "The 17-year-old schoolgirl ~ cute (tag:1.2) \u00e9\u00f1 \u597d";
        String corrupted = new String(original.getBytes(StandardCharsets.UTF_16LE), StandardCharsets.UTF_16BE);
        assertNotEquals(original, corrupted, "test corruption was a no-op");
        assertEquals(original, TextNormalizer.fixUtf16Mojibake(corrupted),
            "fixUtf16Mojibake did not restore the corrupted text");
    }
}
