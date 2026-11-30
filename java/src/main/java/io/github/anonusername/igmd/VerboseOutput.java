package io.github.anonusername.igmd;

/** Global verbose-output flag (mirrors Python {@code VERBOSE_OUTPUT} / {@code set_verbose_output}). */
public final class VerboseOutput {
    public static volatile boolean enabled = false;

    public static void setVerboseOutput(boolean value) {
        enabled = value;
    }

    public static void log(String message) {
        if (enabled) {
            System.out.println(message);
        }
    }

    private VerboseOutput() {
    }
}
