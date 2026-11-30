package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Parses SwarmUI metadata: the PNG "parameters" chunk containing
 * {"sui_image_params": {prompt, negativeprompt, model, seed, steps, cfgscale,
 * sampler, width, height, loras, loraweights, date, ...}} — or the bare
 * dict without the wrapper.
 */
public final class SwarmUIParser {

    public static FileParameters parse(String raw) {
        JsonNode data = ComfyUIParser.tryJson(raw);
        if (!ComfyUIParser.isObject(data)) {
            return null;
        }
        JsonNode sui = data.has("sui_image_params") ? data.get("sui_image_params") : data;
        if (!sui.isObject() || !(sui.has("prompt") || sui.has("steps") || sui.has("seed"))) {
            return null;
        }
        FileParameters params = new FileParameters(null);
        params.parameters = raw;
        params.prompt = ComfyUIParser.textOrNull(sui.get("prompt"));
        String negative = ComfyUIParser.textOrNull(sui.get("negativeprompt"));
        params.negativePrompt = (negative != null && !negative.isEmpty())
            ? negative
            : ComfyUIParser.textOrNull(sui.get("negativePrompt"));
        params.model = ComfyUIParser.textOrNull(sui.get("model"));
        params.seed = ComfyUIParser.asInt(sui.get("seed"));
        params.steps = ComfyUIParser.asInt(sui.get("steps"));
        params.cfgScale = ComfyUIParser.asFloat(truthyOr(sui.get("cfgscale"), sui.get("cfg_scale")));
        params.sampler = ComfyUIParser.textOrNull(sui.get("sampler"));
        params.width = ComfyUIParser.asInt(sui.get("width"));
        params.height = ComfyUIParser.asInt(sui.get("height"));
        params.clipSkip = ComfyUIParser.asInt(sui.get("clipstopatlayer"));
        params.createdDate = ComfyUIParser.textOrNull(sui.get("date"));
        JsonNode loras = sui.get("loras");
        JsonNode weights = sui.get("loraweights");
        if (loras != null && loras.isArray() && !loras.isEmpty()) {
            List<Map<String, Object>> out = new ArrayList<>();
            for (int i = 0; i < loras.size(); i++) {
                JsonNode name = loras.get(i);
                String nameStr = name.isTextual() ? name.asText() : String.valueOf(ComfyUIParser.textOrNull(name));
                Double weight = (weights != null && weights.isArray() && i < weights.size())
                    ? ComfyUIParser.asFloat(weights.get(i))
                    : null;
                out.add(ComfyUIParser.loraMap(null, nameStr, weight, null, null));
            }
            params.loras = out;
        }
        return params.hasMetadata() ? params : null;
    }

    /** Python {@code a or b} for JSON values (null / 0 / "" fall through to b). */
    private static JsonNode truthyOr(JsonNode a, JsonNode b) {
        if (a == null || a.isNull()) {
            return b;
        }
        if (a.isNumber() && a.asDouble() == 0.0) {
            return b;
        }
        if (a.isTextual() && a.asText().isEmpty()) {
            return b;
        }
        return a;
    }

    private SwarmUIParser() {
    }
}
