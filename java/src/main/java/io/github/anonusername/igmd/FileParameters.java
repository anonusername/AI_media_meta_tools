package io.github.anonusername.igmd;

import java.util.List;
import java.util.Map;

/**
 * Data container for extracted metadata fields (1:1 port of the Python FileParameters).
 *
 * <p>{@link #hasMetadata()} mirrors Python's {@code any([...])} truthiness: null,
 * empty strings, zero numbers and empty lists are all falsy.
 */
public class FileParameters {
    public String path;
    /** null or a MetaFormat value, e.g. "A1111", "NovelAI" — a plain String, not the enum. */
    public String format;
    public String prompt;
    public String negativePrompt;
    public Long steps;
    public String sampler;
    public Double cfgScale;
    /**
     * All integral fields are 64-bit (long): Python int is unbounded and legacy
     * ComfyUI seeds exceed 32 bits (e.g. 549734235935568).
     */
    public Long seed;
    public Long width;
    public Long height;
    public String modelHash;
    public String model;
    public Long batchSize;
    public Long batchPos;
    public String otherParameters;
    /** Raw metadata text (A1111 string / JSON). */
    public String parameters;
    public Double aestheticScore;
    public String hyperNetwork;
    public Double hyperNetworkStrength;
    public Long clipSkip;
    public Long ensd;
    public Double promptStrength;
    public String createdDate;
    public List<Map<String, Object>> loras;
    public List<Map<String, Object>> civitaiResources;
    public Long fileSize;
    public boolean noMetadata = false;

    public FileParameters() {
    }

    public FileParameters(String path) {
        this.path = path;
    }

    /** True if any generation-metadata field was populated (Python has_metadata). */
    public boolean hasMetadata() {
        return truthy(prompt)
            || truthy(negativePrompt)
            || truthy(sampler)
            || num(seed)
            || num(cfgScale)
            || truthy(model)
            || truthy(modelHash)
            || num(steps)
            || num(width)
            || num(height)
            || truthy(parameters)
            || (loras != null && !loras.isEmpty());
    }

    /** Python truthiness for strings. */
    static boolean truthy(String s) {
        return s != null && !s.isEmpty();
    }

    /** Python truthiness for numbers (0 is falsy). */
    static boolean num(Number n) {
        return n != null && n.doubleValue() != 0.0;
    }

    /** Copy all populated fields from source into this (Python _copy_parsed_fields). */
    public void copyFrom(FileParameters source) {
        if (source.prompt != null) prompt = source.prompt;
        if (source.negativePrompt != null) negativePrompt = source.negativePrompt;
        if (source.steps != null) steps = source.steps;
        if (source.sampler != null) sampler = source.sampler;
        if (source.cfgScale != null) cfgScale = source.cfgScale;
        if (source.seed != null) seed = source.seed;
        if (source.width != null) width = source.width;
        if (source.height != null) height = source.height;
        if (source.modelHash != null) modelHash = source.modelHash;
        if (source.model != null) model = source.model;
        if (source.batchSize != null) batchSize = source.batchSize;
        if (source.batchPos != null) batchPos = source.batchPos;
        if (source.otherParameters != null) otherParameters = source.otherParameters;
        if (source.parameters != null) parameters = source.parameters;
        if (source.aestheticScore != null) aestheticScore = source.aestheticScore;
        if (source.hyperNetwork != null) hyperNetwork = source.hyperNetwork;
        if (source.hyperNetworkStrength != null) hyperNetworkStrength = source.hyperNetworkStrength;
        if (source.clipSkip != null) clipSkip = source.clipSkip;
        if (source.ensd != null) ensd = source.ensd;
        if (source.promptStrength != null) promptStrength = source.promptStrength;
        if (source.createdDate != null) createdDate = source.createdDate;
        if (source.loras != null) loras = source.loras;
        if (source.civitaiResources != null) civitaiResources = source.civitaiResources;
    }
}
