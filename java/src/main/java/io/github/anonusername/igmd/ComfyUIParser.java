package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses ComfyUI-based metadata (1:1 port of the Python ComfyUIParser):
 *
 * <ul>
 *   <li>the "generation_data" PNG chunk written by the NovelAI ComfyUI plugin
 *       (a JSON document with prompt/negativePrompt/steps/cfgScale/seed/... and a
 *       "models" list, usually with one trailing NUL byte),</li>
 *   <li>the raw ComfyUI API-format workflow graph stored in the "prompt" PNG chunk
 *       or in a JPEG EXIF UserComment — including the "resource-stack" graphs
 *       exported by Assists in Research (truncated tail + double-encoded extraMetadata),</li>
 *   <li>the ComfyUI legacy (lightgraph) workflow stored in the "workflow" PNG chunk
 *       (fallback when generation_data / API prompt are absent or unparsable).</li>
 * </ul>
 *
 * <p>See docs/reference-metadata-format-quirks.md for the non-obvious behaviors
 * these methods deliberately reproduce.
 */
public final class ComfyUIParser {

    private static final List<String> SAMPLER_TYPES = List.of("KSampler", "KSampler_A1111");
    private static final List<String> CHECKPOINT_TYPES = List.of("CheckpointLoaderSimple", "ECHOCheckpointLoaderSimple");
    private static final List<String> LORA_TYPES = List.of("LoraLoader", "LoraLoaderModelOnly");
    private static final Pattern LORA_TAG_RE = Pattern.compile("<lora:([^:]+):([0-9]+(?:\\.[0-9]+)?)>");

    /**
     * Tolerant JSON parse (Python json.loads + raw_decode + truncated-tail salvage):
     * <ol>
     *   <li>plain parse;</li>
     *   <li>tolerate trailing garbage (e.g. the extra NUL in generation_data);</li>
     *   <li>tolerate a truncated tail (observed in AIR "resource-stack" EXIF comments:
     *       the final '}' is lost and a stray replacement character is left behind) —
     *       strip up to 32 trailing characters and retry, closing the outermost
     *       object/array when needed.</li>
     * </ol>
     */
    public static JsonNode tryJson(String raw) {
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        String text = TextNormalizer.lstripChars(TextNormalizer.pyStrip(raw), '\ufeff');
        if (text.isEmpty()) {
            return null;
        }
        // Jackson readTree parses the first JSON document and tolerates trailing
        // garbage (the extra NUL in generation_data) — the equivalent of Python's
        // raw_decode step.
        try {
            JsonNode node = MAPPER.readTree(text);
            if (node != null && !node.isMissingNode()) {
                return node;
            }
        } catch (Exception ignored) {
        }
        // Tolerate a truncated tail.
        int stop = Math.max(text.length() - 32, 0);
        for (int cut = text.length(); cut > stop; cut--) {
            String t = TextNormalizer.pyRstrip(text.substring(0, cut));
            if (t.isEmpty()) {
                continue;
            }
            for (String closer : new String[]{"", "}", "]"}) {
                try {
                    JsonNode node = MAPPER.readTree(t + closer);
                    if (node != null && !node.isMissingNode()) {
                        return node;
                    }
                } catch (Exception ignored) {
                }
            }
        }
        return null;
    }

    private static final ObjectMapper MAPPER = JsonUtil.MAPPER;

    // ------------------------------------------------------------------
    // JSON value coercion (mirrors Python int()/float() with try/except)
    // ------------------------------------------------------------------

    /** Python {@code int(value)} with try/except → null. Accepts JSON numbers (integral or
     * floating, truncated like Python int(25.5) → 25) and numeric strings; booleans/objects → null. */
    public static Long asInt(JsonNode value) {
        if (value == null || value.isNull() || value.isMissingNode()) {
            return null;
        }
        if (value.isIntegralNumber()) {
            return value.asLong();
        }
        if (value.isFloatingPointNumber()) {
            return (long) value.asDouble();
        }
        if (value.isTextual()) {
            try {
                return Long.parseLong(value.asText().trim());
            } catch (NumberFormatException ignored) {
            }
        }
        return null;
    }

    /** Python {@code float(value)} with try/except → null. */
    public static Double asFloat(JsonNode value) {
        if (value == null || value.isNull() || value.isMissingNode()) {
            return null;
        }
        if (value.isIntegralNumber()) {
            return (double) value.asLong();
        }
        if (value.isFloatingPointNumber()) {
            return value.asDouble();
        }
        if (value.isTextual()) {
            try {
                return Double.parseDouble(value.asText().trim());
            } catch (NumberFormatException ignored) {
            }
        }
        return null;
    }

    static boolean isObject(JsonNode node) {
        return node != null && node.isObject();
    }

    /** Null for missing/JSON-null; the text for strings; String form otherwise. */
    static String textOrNull(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        if (node.isTextual()) {
            return node.asText();
        }
        return node.toString();
    }

    /** Python {@code str(node.get(field, default))}. */
    static String strOr(JsonNode node, String field, String defaultValue) {
        JsonNode v = node == null ? null : node.get(field);
        if (v == null || v.isNull() || v.isMissingNode()) {
            return defaultValue;
        }
        if (v.isTextual()) {
            return v.asText();
        }
        return v.toString();
    }

    // ------------------------------------------------------------------
    // NovelAI ComfyUI generation_data
    // ------------------------------------------------------------------

    /** Parse a NovelAI ComfyUI "generation_data" chunk. */
    public static FileParameters parseNovelaiGenerationData(String raw) {
        JsonNode data = tryJson(raw);
        if (!isObject(data)) {
            return null;
        }
        if (!(data.has("negativePrompt") || data.has("samplerName") || data.has("steps") || data.has("seed"))) {
            return null;
        }
        FileParameters params = new FileParameters(null);
        params.parameters = raw;
        params.prompt = textOrNull(data.get("prompt"));
        params.negativePrompt = textOrNull(data.get("negativePrompt"));
        // Values may arrive as JSON numbers or numeric strings.
        params.width = asInt(data.get("width"));
        params.height = asInt(data.get("height"));
        params.steps = asInt(data.get("steps"));
        params.cfgScale = asFloat(data.get("cfgScale"));
        params.seed = asInt(data.get("seed"));
        params.clipSkip = asInt(data.get("clipSkip"));
        params.sampler = truthy(textOrNull(data.get("samplerName")))
            ? textOrNull(data.get("samplerName"))
            : textOrNull(data.get("ksamplerName"));
        JsonNode base = data.get("baseModel");
        if (base != null && base.isObject()) {
            params.model = textOrNull(base.get("modelFileName"));
            params.modelHash = textOrNull(base.get("hash"));
        }
        List<Map<String, Object>> loras = new ArrayList<>();
        JsonNode models = data.get("models");
        if (models != null && models.isArray()) {
            for (JsonNode m : models) {
                if (m.isObject() && "LORA".equals(textOrNull(m.get("type")))) {
                    loras.add(loraMap(
                        textOrNull(m.get("label")),
                        textOrNull(m.get("modelFileName")),
                        asFloat(m.get("weight")),
                        textOrNull(m.get("baseModel")),
                        textOrNull(m.get("hash"))));
                }
            }
        }
        if (!loras.isEmpty()) {
            params.loras = loras;
        }
        return params.hasMetadata() ? params : null;
    }

    private static boolean truthy(String s) {
        return s != null && !s.isEmpty();
    }

    // ------------------------------------------------------------------
    // ComfyUI API-format workflow graph
    // ------------------------------------------------------------------

    /**
     * Parse a ComfyUI API-format workflow graph (the node-id → node dict stored in the
     * "prompt" PNG chunk, or in a JPEG EXIF UserComment — including the
     * "resource-stack" graphs exported by Assists in Research).
     *
     * <p>Extracts the positive/negative prompt, KSampler settings, checkpoint and
     * LoRA loaders. Prompt assignment: node _meta.title ("Positive"/"Negative")
     * when present, otherwise first text node = positive and second = negative
     * by convention.
     */
    public static FileParameters parseApiWorkflow(String raw) {
        JsonNode wf = tryJson(raw);
        if (!isObject(wf) || wf.size() == 0) {
            return null;
        }
        FileParameters params = new FileParameters(null);
        params.parameters = raw;
        Map<String, String> titled = new LinkedHashMap<>();
        List<String> texts = new ArrayList<>();
        for (JsonNode node : wf) {
            if (!node.isObject()) {
                continue;
            }
            String classType = strOr(node, "class_type", "");
            JsonNode inputs = node.get("inputs");
            if (inputs == null || !inputs.isObject()) {
                inputs = JsonUtil.MAPPER.createObjectNode();
            }
            // "CLIPTextEncode" as a substring covers CLIPTextEncode,
            // BNK_CLIPTextEncodeAdvanced, smZ CLIPTextEncode, etc.
            if (classType.contains("CLIPTextEncode")) {
                JsonNode t = inputs.get("text");
                if (t != null && t.isTextual()) {
                    String text = TextNormalizer.pyStrip(t.asText());
                    if (!text.isEmpty() && !text.equals("ECHO_EMPTY")) {
                        JsonNode meta = node.get("_meta");
                        if (meta == null || !meta.isObject()) {
                            meta = JsonUtil.MAPPER.createObjectNode();
                        }
                        String title = strOr(meta, "title", "").toLowerCase();
                        if (title.equals("positive") || title.equals("negative")) {
                            titled.put(title, text);
                        } else {
                            texts.add(text);
                        }
                    }
                }
            } else if (SAMPLER_TYPES.contains(classType)) {
                JsonNode seed = inputs.get("seed");
                if (params.seed == null && seed != null && seed.isIntegralNumber()) {
                    params.seed = seed.asLong();
                }
                JsonNode steps = inputs.get("steps");
                if (params.steps == null && steps != null && steps.isIntegralNumber()) {
                    params.steps = steps.asLong();
                }
                JsonNode cfg = inputs.get("cfg");
                if (params.cfgScale == null && cfg != null && cfg.isNumber()) {
                    params.cfgScale = cfg.asDouble();
                }
                JsonNode sampler = inputs.get("sampler_name");
                if (params.sampler == null && sampler != null && sampler.isTextual()) {
                    params.sampler = sampler.asText();
                }
            } else if (CHECKPOINT_TYPES.contains(classType)) {
                JsonNode ckpt = inputs.get("ckpt_name");
                if (params.model == null && ckpt != null && ckpt.isTextual()) {
                    params.model = ckpt.asText();
                }
            } else if (LORA_TYPES.contains(classType)) {
                JsonNode name = inputs.get("lora_name");
                if (name != null && name.isTextual() && !name.asText().trim().isEmpty()) {
                    addLora(params, null, name.asText().trim(), asFloat(inputs.get("strength_model")), null, null);
                }
            } else if (classType.equals("LoraTagLoader")) {
                JsonNode t = inputs.get("text");
                if (t != null && t.isTextual()) {
                    Matcher lm = LORA_TAG_RE.matcher(t.asText());
                    while (lm.find()) {
                        addLora(params, null, lm.group(1), Double.parseDouble(lm.group(2)), null, null);
                    }
                }
            }
        }
        if (titled.containsKey("positive")) {
            params.prompt = titled.get("positive");
        }
        if (titled.containsKey("negative")) {
            params.negativePrompt = titled.get("negative");
        }
        if (!texts.isEmpty()) {
            if (params.prompt == null) {
                params.prompt = texts.get(0);
            }
            if (params.negativePrompt == null && texts.size() > 1 && !texts.get(1).equals(texts.get(0))) {
                params.negativePrompt = texts.get(1);
            }
        }
        // The AIR "resource-stack" exporter may also carry the prompt and
        // parameters in a double-encoded "extraMetadata" JSON string. Use it
        // only for fields the node graph did not provide.
        for (JsonNode value : wf) {
            if (!value.isTextual()) {
                continue;
            }
            JsonNode meta = tryJson(value.asText());
            if (!isObject(meta)) {
                continue;
            }
            if (!(meta.has("prompt") || meta.has("negativePrompt") || meta.has("steps") || meta.has("seed"))) {
                continue;
            }
            if (params.prompt == null) {
                params.prompt = textOrNull(meta.get("prompt"));
            }
            if (params.negativePrompt == null) {
                params.negativePrompt = textOrNull(meta.get("negativePrompt"));
            }
            if (params.steps == null) {
                params.steps = asInt(meta.get("steps"));
            }
            if (params.cfgScale == null) {
                params.cfgScale = asFloat(meta.get("cfgScale"));
            }
            if (params.sampler == null) {
                params.sampler = textOrNull(meta.get("sampler"));
            }
            if (params.seed == null) {
                params.seed = asInt(meta.get("seed"));
            }
            break;
        }
        return params.hasMetadata() ? params : null;
    }

    // ------------------------------------------------------------------
    // ComfyUI legacy (lightgraph) workflow
    // ------------------------------------------------------------------

    /**
     * Parse a ComfyUI legacy (lightgraph) workflow: {"last_node_id", "nodes":
     * [{"type", "widgets_values", ...}], "links", ...} as stored in the
     * "workflow" PNG chunk.
     */
    public static FileParameters parseLegacyWorkflow(String raw) {
        JsonNode wf = tryJson(raw);
        if (!isObject(wf)) {
            return null;
        }
        JsonNode nodesNode = wf.get("nodes");
        if (nodesNode == null || !nodesNode.isArray()) {
            return null;
        }
        FileParameters params = new FileParameters(null);
        params.parameters = raw;
        Map<JsonNode, JsonNode> byId = new HashMap<>();
        for (JsonNode node : nodesNode) {
            if (node.isObject()) {
                byId.put(node.get("id"), node);
            }
        }
        // link id → source node id, for positive/negative slot resolution.
        Map<JsonNode, JsonNode> linkSource = new HashMap<>();
        JsonNode links = wf.get("links");
        if (links != null && links.isArray()) {
            for (JsonNode link : links) {
                if (link.isArray() && link.size() >= 2) {
                    linkSource.put(link.get(0), link.get(1));
                }
            }
        }

        String positiveText = null;
        String negativeText = null;
        List<String> texts = new ArrayList<>();
        // Resolve the sampler's positive/negative input links to their source
        // CLIPTextEncode nodes (the node array order is not reliable — it is
        // backwards in real files).
        for (JsonNode node : nodesNode) {
            if (!node.isObject()) {
                continue;
            }
            String type = strOr(node, "type", "");
            if (!type.equals("KSampler") && !type.equals("KSamplerAdvanced")) {
                continue;
            }
            JsonNode inputs = node.get("inputs");
            if (inputs == null || !inputs.isArray()) {
                continue;
            }
            for (JsonNode slot : inputs) {
                if (!slot.isObject()) {
                    continue;
                }
                String slotName = strOr(slot, "name", "");
                if (!slotName.equals("positive") && !slotName.equals("negative")) {
                    continue;
                }
                JsonNode linkId = slot.get("link");
                if (linkId == null || linkId.isNull()) {
                    continue;
                }
                JsonNode from = linkSource.get(linkId);
                if (from == null) {
                    continue;
                }
                JsonNode src = byId.get(from);
                if (src == null || !src.isObject() || !strOr(src, "type", "").equals("CLIPTextEncode")) {
                    continue;
                }
                String text = firstWidgetText(src);
                if (text == null) {
                    continue;
                }
                if (slotName.equals("positive") && positiveText == null) {
                    positiveText = text;
                } else if (slotName.equals("negative") && negativeText == null) {
                    negativeText = text;
                }
            }
        }
        for (JsonNode node : nodesNode) {
            if (!node.isObject()) {
                continue;
            }
            String nodeType = strOr(node, "type", "");
            JsonNode widgetsNode = node.get("widgets_values");
            List<JsonNode> widgets = new ArrayList<>();
            if (widgetsNode != null && widgetsNode.isArray()) {
                for (JsonNode w : widgetsNode) {
                    widgets.add(w);
                }
            }
            if (nodeType.equals("CLIPTextEncode")) {
                String t = firstWidgetText(node);
                if (t != null) {
                    texts.add(t);
                }
            } else if (nodeType.equals("KSampler")) {
                // widgets: [seed, control_after_generate, steps, cfg, sampler, scheduler, denoise]
                // One try block: an exception aborts the remaining assignments,
                // exactly like the Python version.
                try {
                    if (params.seed == null) {
                        params.seed = pyInt(widgets.get(0));
                    }
                    if (params.steps == null) {
                        params.steps = pyInt(widgets.get(2));
                    }
                    if (params.cfgScale == null) {
                        params.cfgScale = pyFloat(widgets.get(3));
                    }
                    if (params.sampler == null) {
                        params.sampler = pyStr(widgets.get(4));
                    }
                } catch (RuntimeException ignored) {
                }
            } else if (nodeType.equals("KSamplerAdvanced")) {
                // widgets: [seed, control_after_generate, steps, add_noise, cfg, sampler, scheduler, ...]
                try {
                    if (params.seed == null) {
                        params.seed = pyInt(widgets.get(0));
                    }
                    if (params.steps == null) {
                        params.steps = pyInt(widgets.get(2));
                    }
                    if (params.cfgScale == null) {
                        params.cfgScale = pyFloat(widgets.get(4));
                    }
                    if (params.sampler == null) {
                        params.sampler = pyStr(widgets.get(5));
                    }
                } catch (RuntimeException ignored) {
                }
            } else if (nodeType.equals("CheckpointLoaderSimple")) {
                if (!widgets.isEmpty() && widgets.get(0).isTextual() && params.model == null) {
                    params.model = widgets.get(0).asText();
                }
            } else if ((nodeType.equals("LoraLoader") || nodeType.equals("LoraLoaderModelOnly")) && widgets.size() >= 2) {
                if (widgets.get(0).isTextual()) {
                    addLora(params, null, widgets.get(0).asText(), asFloat(widgets.get(1)), null, null);
                }
            }
        }
        if (positiveText == null && !texts.isEmpty()) {
            positiveText = texts.get(0);
        }
        if (negativeText == null && texts.size() > 1 && !texts.get(1).equals(texts.get(0))) {
            negativeText = texts.get(1);
        }
        params.prompt = positiveText;
        params.negativePrompt = negativeText;
        return params.hasMetadata() ? params : null;
    }

    private static String firstWidgetText(JsonNode node) {
        JsonNode widgets = node.get("widgets_values");
        if (widgets == null || !widgets.isArray() || widgets.size() == 0) {
            return null;
        }
        JsonNode first = widgets.get(0);
        if (first == null || !first.isTextual()) {
            return null;
        }
        String text = TextNormalizer.pyStrip(first.asText());
        return text.isEmpty() ? null : text;
    }

    /** Python {@code int(widgets[i])} — throws on index/ValueError/TypeError so the caller's try/catch aborts. */
    private static Long pyInt(JsonNode value) {
        if (value == null || value.isNull()) {
            throw new NumberFormatException("null");
        }
        if (value.isIntegralNumber()) {
            return value.asLong();
        }
        if (value.isFloatingPointNumber()) {
            return (long) value.asDouble();
        }
        if (value.isTextual()) {
            try {
                return Long.parseLong(value.asText().trim());
            } catch (NumberFormatException e) {
                throw new NumberFormatException(value.asText());
            }
        }
        throw new NumberFormatException(String.valueOf(value));
    }

    /** Python {@code float(widgets[i])} — throws like pyInt. */
    private static Double pyFloat(JsonNode value) {
        if (value == null || value.isNull()) {
            throw new NumberFormatException("null");
        }
        if (value.isIntegralNumber()) {
            return (double) value.asLong();
        }
        if (value.isFloatingPointNumber()) {
            return value.asDouble();
        }
        if (value.isTextual()) {
            try {
                return Double.parseDouble(value.asText().trim());
            } catch (NumberFormatException e) {
                throw new NumberFormatException(value.asText());
            }
        }
        throw new NumberFormatException(String.valueOf(value));
    }

    /** Python {@code str(widgets[i])}. */
    private static String pyStr(JsonNode value) {
        if (value == null || value.isNull()) {
            return "None";
        }
        if (value.isTextual()) {
            return value.asText();
        }
        return value.toString();
    }

    // ------------------------------------------------------------------
    // LoRA list helper (shared by the three ComfyUI parsers + NovelAI generation_data)
    // ------------------------------------------------------------------

    static void addLora(FileParameters params, String label, String name, Double weight, String baseModel, String hash) {
        if (params.loras == null) {
            params.loras = new ArrayList<>();
        }
        params.loras.add(loraMap(label, name, weight, baseModel, hash));
    }

    static Map<String, Object> loraMap(String label, String name, Double weight, String baseModel, String hash) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("label", label);
        map.put("name", name);
        map.put("weight", weight);
        map.put("base_model", baseModel);
        map.put("hash", hash);
        return map;
    }

    private ComfyUIParser() {
    }
}
