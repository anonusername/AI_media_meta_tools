package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Detects which generator format the metadata text(s) come from
 * (1:1 port of the Python MetadataFormatDetector).
 *
 * <p>Detection order: per-chunk JSON first (NovelAI generation_data → SwarmUI →
 * NovelAI API → ComfyUI API workflow → ComfyUI legacy), then A1111 markers
 * (≥2 distinct) on the text chunks, then InvokeAI (version + prompt), then the
 * NovelAI bare-PNG markers (software="NovelAI" / title="AI generated image"),
 * then Unknown.
 */
public final class MetadataFormatDetector {

    private static final Pattern A1111_MARKER_RE = Pattern.compile(
        "(?:Negative prompt:)|(?:Steps:\\s*\\d)|(?:Sampler:\\s*\\S)|(?:CFG scale:\\s*[0-9])"
        + "(?:Seed:\\s*-?\\d)|(?:Size:\\s*\\d+[xX]\\d+)|(?:Model hash:\\s*[0-9a-fA-F]+)"
        + "(?:Clip skip:\\s*\\d)");

    /** True when at least two distinct A1111 "Key: Value" markers are present. */
    public static boolean looksLikeA1111(String text) {
        if (text == null || text.isEmpty()) {
            return false;
        }
        Set<String> markers = new HashSet<>();
        Matcher m = A1111_MARKER_RE.matcher(text);
        while (m.find()) {
            markers.add(TextNormalizer.pyStrip(m.group().split(":")[0]));
        }
        return markers.size() >= 2;
    }

    /**
     * Detect the format from normalized chunk text, keyed by lowercase
     * chunk/key name (e.g. "generation_data", "prompt", "parameters").
     * Chunk order is significant (first JSON match wins) — pass a
     * LinkedHashMap in file order.
     */
    public static MetaFormat detect(Map<String, String> chunks) {
        for (Map.Entry<String, String> entry : chunks.entrySet()) {
            JsonNode obj = ComfyUIParser.tryJson(entry.getValue());
            if (!ComfyUIParser.isObject(obj)) {
                continue;
            }
            if ((obj.has("negativePrompt") || obj.has("samplerName")) && (obj.has("steps") || obj.has("seed"))) {
                return MetaFormat.NovelAI;            // NovelAI ComfyUI generation_data
            }
            if (obj.has("sui_image_params")) {
                return MetaFormat.SwarmUI;
            }
            if (obj.has("uc") && (obj.has("scale") || obj.has("uncond_scale"))) {
                return MetaFormat.NovelAI;            // NovelAI API JSON
            }
            if (firstValuesContainClassType(obj)) {
                return MetaFormat.ComfyUI;            // API-format workflow graph
            }
            JsonNode nodes = obj.get("nodes");
            if (nodes != null && nodes.isArray() && (obj.has("last_node_id") || obj.has("last_link_id"))) {
                return MetaFormat.ComfyUI;            // legacy lightgraph workflow
            }
        }
        for (String key : new String[]{"parameters", "prompt", "workflow", "description"}) {
            if (looksLikeA1111(chunks.getOrDefault(key, ""))) {
                return MetaFormat.A1111;
            }
        }
        for (Map.Entry<String, String> entry : chunks.entrySet()) {
            JsonNode obj = ComfyUIParser.tryJson(entry.getValue());
            if (ComfyUIParser.isObject(obj) && obj.has("version") && obj.has("prompt")) {
                return MetaFormat.InvokeAI;
            }
        }
        // NovelAI bare PNG: software="NovelAI" (and/or title "AI generated image")
        // with the prompt in the description chunk.
        String software = TextNormalizer.pyStrip(chunks.getOrDefault("software", "")).toLowerCase();
        if (software.equals("novelai")
            || TextNormalizer.pyStrip(chunks.getOrDefault("title", "")).toLowerCase().equals("ai generated image")) {
            return MetaFormat.NovelAI;
        }
        return MetaFormat.Unknown;
    }

    /** First 100 top-level values: any dict with "class_type" marks an API workflow graph. */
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

    private MetadataFormatDetector() {
    }
}
