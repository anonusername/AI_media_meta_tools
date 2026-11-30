package io.github.anonusername.igmd;

/**
 * Metadata format families. {@link #value()} matches the Python
 * {@code MetaFormat} enum values exactly (stored on FileParameters.format as a plain string).
 */
public enum MetaFormat {
    A1111("A1111"),
    NovelAI("NovelAI"),
    InvokeAI("InvokeAI"),
    EasyDiffusion("EasyDiffusion"),
    Fooocus("Fooocus"),
    ComfyUI("ComfyUI"),
    SwarmUI("SwarmUI"),
    StableDiffusion("Stable Diffusion"),
    Unknown("Unknown");

    private final String value;

    MetaFormat(String value) {
        this.value = value;
    }

    public String value() {
        return value;
    }
}
