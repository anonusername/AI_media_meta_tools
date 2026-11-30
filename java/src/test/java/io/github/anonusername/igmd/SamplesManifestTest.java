package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The oracle: every sample in testdata/samples/ verified against
 * testdata/expected/samples.json — the <b>same manifest</b> the Python
 * test_samples.py reads, so the two implementations test identical
 * expectations.
 *
 * <p>Covers must_detect/has_metadata, format, exact field values
 * (seed/steps/cfg/sampler/model/sizes/clip_skip/created_date), prompt and
 * negative-prompt prefixes, LoRA counts, and a no-leftover-mojibake sweep.
 *
 * <p>Runs with the module directory (java/) as working directory, so
 * testdata resolves to ../testdata; override with -Digmd.testdata=/path.
 */
class SamplesManifestTest {

    /** Leftover UTF-16 byte-swap artifacts (same ranges as TextNormalizer). */
    private static final Pattern MOJIBAKE_RE = Pattern.compile(
        "[\\u2000-\\u206f\\u3000-\\u303f\\u3100-\\u31ff\\u4e00-\\u9fff\\uf900-\\ufaff\\uac00-\\ud7af\\u0e00-\\u0e7f]");

    private static Path testdata() {
        return Paths.get(System.getProperty("igmd.testdata", "../testdata"))
            .toAbsolutePath()
            .normalize();
    }

    @Test
    @DisplayName("all 15 samples match the manifest")
    void allSamplesMatchManifest() throws Exception {
        JsonNode root = JsonUtil.MAPPER.readTree(
            Files.readString(testdata().resolve("expected").resolve("samples.json")));
        JsonNode samples = root.get("samples");
        assertTrue(samples != null && samples.isArray(), "manifest has no samples array");

        List<String> errors = new ArrayList<>();
        for (JsonNode entry : samples) {
            checkSample(entry, errors);
        }
        assertEquals(15, samples.size(), "manifest entry count changed — update this expectation");
        assertTrue(errors.isEmpty(), String.join(System.lineSeparator(), errors));
    }

    private static void checkSample(JsonNode entry, List<String> errors) {
        String name = entry.get("file").asText();
        Path path = testdata().resolve("samples").resolve(name);
        if (!Files.exists(path)) {
            errors.add(name + ": file missing from testdata/samples/");
            return;
        }

        FileParameters fp = ImageGenerationMetadata.readMetadata(path);

        boolean mustDetect = entry.get("must_detect").asBoolean();
        if (fp.hasMetadata() != mustDetect) {
            errors.add(name + ": has_metadata=" + fp.hasMetadata() + ", manifest says " + mustDetect);
        }
        JsonNode expectedFormat = entry.get("format");
        if (expectedFormat != null && !expectedFormat.isNull()
            && !Objects.equals(fp.format, expectedFormat.asText())) {
            errors.add(name + ": format=" + fp.format + ", manifest says " + expectedFormat.asText());
        }

        JsonNode expect = entry.get("expect");
        if (expect == null) {
            return;
        }
        for (String field : new String[]{"seed", "steps", "model", "model_hash", "sampler",
                                        "width", "height", "clip_skip", "created_date"}) {
            if (!expect.has(field)) {
                continue;
            }
            Object actual = switch (field) {
                case "seed" -> fp.seed;
                case "steps" -> fp.steps;
                case "model" -> fp.model;
                case "model_hash" -> fp.modelHash;
                case "sampler" -> fp.sampler;
                case "width" -> fp.width;
                case "height" -> fp.height;
                case "clip_skip" -> fp.clipSkip;
                case "created_date" -> fp.createdDate;
                default -> null;
            };
            JsonNode expected = expect.get(field);
            Object expectedValue = expected.isNumber() ? expected.asLong() : expected.asText();
            if (!Objects.equals(actual, expectedValue)) {
                errors.add(name + ": " + field + "=" + actual + ", manifest says " + expectedValue);
            }
        }
        for (String field : new String[]{"cfg_scale", "prompt_strength"}) {
            if (!expect.has(field)) {
                continue;
            }
            Double actual = "cfg_scale".equals(field) ? fp.cfgScale : fp.promptStrength;
            double expected = expect.get(field).asDouble();
            if (actual == null || Math.round(actual * 1e6) != Math.round(expected * 1e6)) {
                errors.add(name + ": " + field + "=" + actual + ", manifest says " + expected);
            }
        }
        if (expect.has("prompt_prefix")) {
            String prefix = expect.get("prompt_prefix").asText();
            if (fp.prompt == null || !fp.prompt.startsWith(prefix)) {
                errors.add(name + ": prompt " + preview(fp.prompt) + " does not start with " + preview(prefix));
            }
        }
        if (expect.has("negative_prompt_prefix")) {
            String prefix = expect.get("negative_prompt_prefix").asText();
            if (fp.negativePrompt == null || !fp.negativePrompt.startsWith(prefix)) {
                errors.add(name + ": negative_prompt " + preview(fp.negativePrompt)
                    + " does not start with " + preview(prefix));
            }
        }
        if (expect.has("loras")) {
            int got = fp.loras == null ? 0 : fp.loras.size();
            if (got != expect.get("loras").asInt()) {
                errors.add(name + ": loras count=" + got + ", manifest says " + expect.get("loras").asInt());
            }
        }
        for (String field : new String[]{"prompt", "negative_prompt"}) {
            String value = "prompt".equals(field) ? fp.prompt : fp.negativePrompt;
            if (value != null && MOJIBAKE_RE.matcher(value).find()) {
                errors.add(name + ": " + field + " contains mojibake: " + preview(value));
            }
        }
    }

    private static String preview(String s) {
        if (s == null) {
            return "null";
        }
        return "'" + s.substring(0, Math.min(60, s.length())) + "'";
    }
}
