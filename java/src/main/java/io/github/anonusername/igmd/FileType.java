package io.github.anonusername.igmd;

/** Image container type, decided from magic bytes (mirrors Python FileType). */
public enum FileType {
    PNG,
    JPEG,
    WebP,
    Other
}
