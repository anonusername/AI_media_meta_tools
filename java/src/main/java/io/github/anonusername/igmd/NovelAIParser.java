package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Parses NovelAI's API-style JSON (a "PromptGenerateRequest" as written by
 * NovelAI into the PNG "comment" chunk, or the compact variant with
 * steps/sampler/seed/scale/uc). The negative prompt is stored in "uc".
 *
 * <p>Two shapes: the full request (has "prompt") and the compact one without
 * "prompt" — in that case the prompt comes from the "description" chunk
 * (passed in as promptFallback). "strength" → promptStrength.
 */
public final class NovelAIParser {

    public static FileParameters parseApiJson(String raw, String promptFallback) {
        JsonNode data = ComfyUIParser.tryJson(raw);
        if (!ComfyUIParser.isObject(data)) {
            return null;
        }
        if (!(data.has("steps") || data.has("sampler") || data.has("seed") || data.has("scale") || data.has("uncond_scale"))) {
            return null;
        }
        FileParameters params = new FileParameters(null);
        params.parameters = raw;
        String prompt = ComfyUIParser.textOrNull(data.get("prompt"));
        params.prompt = (prompt != null && !prompt.isEmpty()) ? prompt : promptFallback;
        params.negativePrompt = ComfyUIParser.textOrNull(data.get("uc"));
        params.steps = ComfyUIParser.asInt(data.get("steps"));
        params.cfgScale = ComfyUIParser.asFloat(data.get("scale"));
        params.seed = ComfyUIParser.asInt(data.get("seed"));
        params.sampler = ComfyUIParser.textOrNull(data.get("sampler"));
        params.width = ComfyUIParser.asInt(data.get("width"));
        params.height = ComfyUIParser.asInt(data.get("height"));
        if (data.get("strength") != null && !data.get("strength").isNull()) {
            params.promptStrength = ComfyUIParser.asFloat(data.get("strength"));
        }
        return params.hasMetadata() ? params : null;
    }

    private NovelAIParser() {
    }
}
