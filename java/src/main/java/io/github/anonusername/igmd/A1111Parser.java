package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses A1111 / Civitai parameter strings such as:
 *
 * <pre>
 * prompt text, (tags)
 * Negative prompt: neg text
 * Steps: 46, Sampler: DPM++ 2M Karras, CFG scale: 10, Seed: 123,
 * Size: 832x1216, Clip skip: 2, Created Date: ..., Civitai resources: [...]
 * </pre>
 *
 * <p>1:1 port of the Python A1111Parser. The key alternation keeps
 * "Model hash" before "Model" so the longer key is never swallowed.
 */
public final class A1111Parser {

    /** A1111-style "Key: Value" keys, longest/most-specific first. */
    private static final String KEYS =
        "Model hash|Model|Steps|Sampler|CFG scale|Seed|Size|Denoise|Clip skip|Version|Batch size|Created Date|Civitai resources";

    private static final Pattern NEG_RE = Pattern.compile("Negative prompt:\\s*");
    private static final Pattern TAIL_RE = Pattern.compile("\\b(?:" + KEYS + "):\\s");
    private static final Pattern STEPS_RE = Pattern.compile("Steps:\\s*(\\d+)");
    private static final Pattern CFG_RE = Pattern.compile("CFG scale:\\s*([0-9]+(?:\\.[0-9]+)?)");
    private static final Pattern SEED_RE = Pattern.compile("Seed:\\s*(-?\\d+)");
    private static final Pattern CLIP_RE = Pattern.compile("Clip skip:\\s*(\\d+)");
    private static final Pattern BATCH_RE = Pattern.compile("Batch size:\\s*(\\d+)");
    private static final Pattern ENSD_RE = Pattern.compile("Ensd:\\s*(-?\\d+)");
    private static final Pattern MODEL_HASH_RE = Pattern.compile("Model hash:\\s*([0-9a-fA-F]+)");
    private static final Pattern MODEL_RE = Pattern.compile(
        "Model:\\s*(.+?)(?:\\s*\\[\\s*([0-9a-fA-F]+)\\s*\\])?(?=\\s*,\\s*(?:" + KEYS + "):\\s|$)",
        Pattern.DOTALL);
    private static final Pattern SAMPLER_RE = Pattern.compile(
        "Sampler:\\s*(.+?)(?=\\s*,\\s*(?:" + KEYS + "):\\s|$)",
        Pattern.DOTALL);
    private static final Pattern SIZE_RE = Pattern.compile("Size:\\s*(\\d+)\\s*[xX]\\s*(\\d+)");
    private static final Pattern CREATED_RE = Pattern.compile("Created Date:\\s*(\\S+)");
    private static final Pattern CIVITAI_RE = Pattern.compile("Civitai resources:\\s*(\\[[^\\]]*\\])", Pattern.DOTALL);

    public static FileParameters parse(String text, FileParameters params) {
        if (params == null) {
            params = new FileParameters(null);
        }
        params.parameters = text;

        // Split off the negative prompt: it ends where the first structured
        // "Key: Value" pair resumes (e.g. "Steps:").
        String tail;
        Matcher neg = NEG_RE.matcher(text);
        if (neg.find()) {
            params.prompt = TextNormalizer.rstripChars(TextNormalizer.pyStrip(text.substring(0, neg.start())), ',');
            String after = text.substring(neg.end());
            Matcher tm = TAIL_RE.matcher(after);
            if (tm.find()) {
                params.negativePrompt = TextNormalizer.rstripChars(TextNormalizer.pyStrip(after.substring(0, tm.start())), ',');
                tail = after.substring(tm.start());
            } else {
                params.negativePrompt = TextNormalizer.rstripChars(TextNormalizer.pyStrip(after), ',');
                tail = "";
            }
        } else {
            params.prompt = TextNormalizer.rstripChars(TextNormalizer.pyStrip(text), ',');
            tail = text;
        }

        // When there is no negative prompt this doubles the text (prompt + " " + tail);
        // re.search first-match semantics make that harmless — ported as-is.
        String haystack = (params.prompt != null ? params.prompt : "") + " " + tail;

        params.steps = grabLong(haystack, STEPS_RE);
        params.cfgScale = grabDouble(haystack, CFG_RE);
        params.seed = grabLong(haystack, SEED_RE);
        params.clipSkip = grabLong(haystack, CLIP_RE);
        params.batchSize = grabLong(haystack, BATCH_RE);
        params.ensd = grabLong(haystack, ENSD_RE);
        params.modelHash = null;
        Matcher m = MODEL_HASH_RE.matcher(haystack);
        if (m.find()) {
            params.modelHash = m.group(1);
        }
        m = MODEL_RE.matcher(haystack);
        if (m.find()) {
            params.model = TextNormalizer.pyStrip(m.group(1));
            if (m.group(2) != null && params.modelHash == null) {
                params.modelHash = m.group(2);
            }
        }
        m = SAMPLER_RE.matcher(haystack);
        if (m.find()) {
            params.sampler = TextNormalizer.pyStrip(m.group(1));
        }
        m = SIZE_RE.matcher(haystack);
        if (m.find()) {
            params.width = Long.parseLong(m.group(1));
            params.height = Long.parseLong(m.group(2));
        }
        m = CREATED_RE.matcher(haystack);
        if (m.find()) {
            // \S+ intentionally swallows the trailing comma ("...Z,") — the oracle
            // manifest preserves it; don't "fix" it.
            params.createdDate = m.group(1);
        }
        m = CIVITAI_RE.matcher(haystack);
        if (m.find()) {
            try {
                JsonNode resources = JsonUtil.MAPPER.readTree(m.group(1));
                if (resources != null && resources.isArray()) {
                    params.civitaiResources = JsonUtil.toMapList(resources);
                }
            } catch (Exception ignored) {
                // JSONDecodeError in Python → pass
            }
        }
        return params;
    }

    private static Long grabLong(String haystack, Pattern pattern) {
        Matcher m = pattern.matcher(haystack);
        return m.find() ? Long.parseLong(m.group(1)) : null;
    }

    private static Double grabDouble(String haystack, Pattern pattern) {
        Matcher m = pattern.matcher(haystack);
        return m.find() ? Double.parseDouble(m.group(1)) : null;
    }

    private A1111Parser() {
    }
}
