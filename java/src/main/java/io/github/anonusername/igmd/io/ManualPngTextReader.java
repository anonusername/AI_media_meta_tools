package io.github.anonusername.igmd.io;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

/**
 * Manual PNG chunk walker — no image library involved.
 *
 * <p>Decoding follows the PNG spec and mirrors Pillow: tEXt / zTXt decode as
 * ISO-8859-1 (Latin-1, byte-preserving), iTXt as UTF-8. Chunk keywords are
 * lowercased. iTXt values are stored as plain text (Pillow's iTXt is a str
 * subclass, so the Python {@code isinstance(value, str)} filter keeps them as
 * text too). CRCs are not validated, and malformed chunks are skipped — both
 * match Pillow's reader behaviour.
 */
public final class ManualPngTextReader implements PngTextReader {

    private static final byte[] PNG_SIGNATURE = {
        (byte) 0x89, 'P', 'N', 'G', (byte) 0x0D, (byte) 0x0A, (byte) 0x1A, (byte) 0x0A
    };

    /** Decompression-bomb guard (Pillow: 64 * MAX_TEXT_CHUNK). */
    private static final int MAX_INFLATED = 64 * 1024 * 1024;

    @Override
    public Map<String, String> readTextChunks(byte[] data) {
        Map<String, String> out = new LinkedHashMap<>();
        if (data == null || data.length < 8) {
            return out;
        }
        for (int i = 0; i < 8; i++) {
            if (data[i] != PNG_SIGNATURE[i]) {
                return out;
            }
        }
        int pos = 8;
        while (pos + 8 <= data.length) {
            int length = u32be(data, pos);
            if (length < 0) {
                break;
            }
            String type = new String(data, pos + 4, 4, StandardCharsets.US_ASCII);
            int body = pos + 8;
            if (body + length + 4 > data.length) {
                break;
            }
            try {
                switch (type) {
                    case "tEXt" -> addText(out, data, body, length, false);
                    case "zTXt" -> addCompressed(out, data, body, length, false);
                    case "iTXt" -> addItxt(out, data, body, length);
                    case "IEND" -> {
                        return out;
                    }
                    default -> { }
                }
            } catch (RuntimeException ignored) {
                // malformed chunk: Pillow skips it
            }
            pos = body + length + 4;
        }
        return out;
    }

    /** tEXt: keyword \0 text (Latin-1). */
    private static void addText(Map<String, String> out, byte[] data, int body, int length, boolean utf8) {
        int nul = indexOfNul(data, body, body + length);
        if (nul < 0) {
            return;
        }
        String key = new String(data, body, nul - body, StandardCharsets.ISO_8859_1).toLowerCase(Locale.ROOT);
        int valueStart = nul + 1;
        int valueLen = body + length - valueStart;
        if (valueLen < 0) {
            return;
        }
        String value = new String(data, valueStart, valueLen,
            utf8 ? StandardCharsets.UTF_8 : StandardCharsets.ISO_8859_1);
        out.put(key, value);
    }

    /** zTXt: keyword \0 compression-flag compression-method \0 compressed-text (Latin-1). */
    private static void addCompressed(Map<String, String> out, byte[] data, int body, int length, boolean utf8) {
        int nul = indexOfNul(data, body, body + length);
        if (nul < 0 || nul + 4 > body + length) {
            return;
        }
        String key = new String(data, body, nul - body, StandardCharsets.ISO_8859_1).toLowerCase(Locale.ROOT);
        int flag = data[nul + 1] & 0xFF;
        int valueStart = nul + 4;
        int valueLen = body + length - valueStart;
        if (valueLen < 0) {
            return;
        }
        String value;
        if (flag == 1) {
            value = inflate(data, valueStart, valueLen, utf8);
        } else {
            value = new String(data, valueStart, valueLen,
                utf8 ? StandardCharsets.UTF_8 : StandardCharsets.ISO_8859_1);
        }
        out.put(key, value);
    }

    /**
     * iTXt: keyword \0 compression-flag compression-method lang \0 translated-keyword \0 text
     * (UTF-8, optionally zlib).
     *
     * <p>The language tag begins at {@code nul + 3} (right after flag + method). It may be
     * empty, in which case the terminator is the byte at {@code nul + 3}; starting the search
     * at {@code nul + 4} (an earlier bug) skips that terminator and mis-parses empty-language
     * iTXt chunks — exactly the case the bulk corpus's NovelAI-via-iTXt PNGs hit.
     */
    private static void addItxt(Map<String, String> out, byte[] data, int body, int length) {
        int nul = indexOfNul(data, body, body + length);
        if (nul < 0 || nul + 4 > body + length) {
            return;
        }
        String key = new String(data, body, nul - body, StandardCharsets.ISO_8859_1).toLowerCase(Locale.ROOT);
        int flag = data[nul + 1] & 0xFF;
        int langEnd = indexOfNul(data, nul + 3, body + length);
        if (langEnd < 0) {
            return;
        }
        int cursor = langEnd + 1;
        int tkeyEnd = indexOfNul(data, cursor, body + length);
        if (tkeyEnd < 0) {
            return;
        }
        cursor = tkeyEnd + 1;
        int valueLen = body + length - cursor;
        if (valueLen < 0) {
            return;
        }
        String value = flag == 1
            ? inflate(data, cursor, valueLen, true)
            : new String(data, cursor, valueLen, StandardCharsets.UTF_8);
        out.put(key, value);
    }

    /** Inflate; wraps DataFormatException so the chunk walker can skip bad chunks. */
    private static String inflate(byte[] data, int off, int len, boolean utf8) {
        Inflater inflater = new Inflater();
        inflater.setInput(data, off, len);
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(Math.max(len, 64));
        byte[] chunk = new byte[8192];
        try {
            while (!inflater.finished()) {
                int n = inflater.inflate(chunk);
                if (n > 0) {
                    buffer.write(chunk, 0, n);
                    if (buffer.size() > MAX_INFLATED) {
                        throw new DataFormatException("Decompressed data too large");
                    }
                } else if (inflater.needsInput()) {
                    break;
                } else if (inflater.needsDictionary()) {
                    throw new DataFormatException("Dictionary required");
                }
            }
        } catch (DataFormatException e) {
            throw new IllegalArgumentException("Bad zlib stream in PNG text chunk", e);
        } finally {
            inflater.end();
        }
        byte[] bytes = buffer.toByteArray();
        return new String(bytes, utf8 ? StandardCharsets.UTF_8 : StandardCharsets.ISO_8859_1);
    }

    private static int indexOfNul(byte[] data, int from, int to) {
        for (int i = from; i < to; i++) {
            if (data[i] == 0) {
                return i;
            }
        }
        return -1;
    }

    private static int u32be(byte[] data, int off) {
        return ((data[off] & 0xFF) << 24) | ((data[off + 1] & 0xFF) << 16)
            | ((data[off + 2] & 0xFF) << 8) | (data[off + 3] & 0xFF);
    }
}
