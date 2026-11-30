package io.github.anonusername.igmd;

import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Repairs mangled metadata text (1:1 port of the Python TextNormalizer).
 *
 * <p>Main case: a UTF-16 payload decoded with the wrong byte order (or with the
 * EXIF charset marker mis-offset) turns Latin text into CJK/Hangul/Thai mojibake.
 * The fix is to re-encode the text as UTF-16LE and decode it as UTF-16BE — i.e.
 * swap the byte order — keeping the result only when it clearly looks more Latin
 * than the input. See docs/reference-utf16-mojibake-repair.md.
 *
 * <p>Java note: {@code String.getBytes(UTF_16LE)} tolerates lone surrogates
 * natively — the equivalent of Python's {@code encode(enc, "surrogatepass")} —
 * so a wrong-endian decode that leaves e.g. U+DF00 (from ß) or U+D83D (from emoji)
 * still round-trips. The try/catch remains for the double-surrogate case.
 */
public final class TextNormalizer {

    /**
     * Characters that indicate byte-swapped UTF-16: CJK ideographs, Hangul,
     * Thai, CJK punctuation and the general-punctuation block that swapped
     * ASCII byte pairs land in.
     */
    static final Pattern MOJIBAKE_RE = Pattern.compile(
        "[\\u2000-\\u206f\\u3000-\\u303f\\u3100-\\u31ff\\u4e00-\\u9fff\\uf900-\\ufaff\\uac00-\\ud7af\\u0e00-\\u0e7f]");

    private static final Pattern MARKER_RE = Pattern.compile("^(?:UNICODE|ASCII)\\b");

    // ------------------------------------------------------------------
    // Python str whitespace helpers (str.isspace / strip / lstrip / rstrip).
    // Java's String.strip only handles chars <= 0x20; Python also treats
    // U+0085 (NEL), U+00A0 (NBSP) and the Unicode space block as whitespace.
    // ------------------------------------------------------------------

    static boolean pyIsSpace(char c) {
        return c == '\t' || c == '\n' || c == '\u000B' || c == '\f' || c == '\r' || c == ' '
            || (c >= '\u001C' && c <= '\u001F')
            || c == '\u0085' || c == '\u00A0'
            || c == '\u1680' || (c >= '\u2000' && c <= '\u200A')
            || c == '\u2028' || c == '\u2029' || c == '\u202F' || c == '\u205F' || c == '\u3000';
    }

    public static String pyStrip(String s) {
        int a = 0;
        int b = s.length();
        while (a < b && pyIsSpace(s.charAt(a))) a++;
        while (b > a && pyIsSpace(s.charAt(b - 1))) b--;
        return s.substring(a, b);
    }

    public static String pyLstrip(String s) {
        int a = 0;
        while (a < s.length() && pyIsSpace(s.charAt(a))) a++;
        return s.substring(a);
    }

    public static String pyRstrip(String s) {
        int b = s.length();
        while (b > 0 && pyIsSpace(s.charAt(b - 1))) b--;
        return s.substring(0, b);
    }

    /** Python rstrip with an explicit character set (used for trailing commas). */
    static String rstripChars(String s, char c) {
        int b = s.length();
        while (b > 0 && s.charAt(b - 1) == c) b--;
        return s.substring(0, b);
    }

    /** Python lstrip with an explicit character set (used for BOMs). */
    static String lstripChars(String s, char... chars) {
        int a = 0;
        while (a < s.length()) {
            boolean found = false;
            for (char c : chars) {
                if (s.charAt(a) == c) {
                    found = true;
                    break;
                }
            }
            if (!found) break;
            a++;
        }
        return s.substring(a);
    }

    // ------------------------------------------------------------------
    // Mojibake repair
    // ------------------------------------------------------------------

    /** Count characters that look like ordinary Latin/ASCII text. */
    static int latinScore(String text) {
        int score = 0;
        for (int i = 0; i < text.length(); i++) {
            int c = text.charAt(i);
            if ((c >= 32 && c <= 126) || (c >= 160 && c <= 255)) score++;
        }
        return score;
    }

    static int countMojibake(String text) {
        Matcher m = MOJIBAKE_RE.matcher(text);
        int count = 0;
        while (m.find()) count++;
        return count;
    }

    /**
     * If text looks like UTF-16 byte-swap mojibake, swap the byte order back
     * (encode as UTF-16LE, decode as UTF-16BE). Returns the original text when
     * the swap does not clearly improve it, so genuine CJK prompts are left
     * untouched.
     */
    public static String fixUtf16Mojibake(String text) {
        if (text == null || text.isEmpty()) {
            return text;
        }
        int suspicious = countMojibake(text);
        if (suspicious < 3) {
            return text;
        }
        int baseScore = latinScore(text);
        for (String[] pair : new String[][] {
            {"UTF-16LE", "UTF-16BE"},
            {"UTF-16BE", "UTF-16LE"},
        }) {
            try {
                String candidate = new String(
                    text.getBytes(Charset.forName(pair[0])),
                    Charset.forName(pair[1]));
                candidate = lstripChars(candidate, '\ufeff', '\ufffe');
                if (latinScore(candidate) > baseScore && countMojibake(candidate) < suspicious) {
                    return candidate;
                }
            } catch (RuntimeException ignored) {
                // wrong-endian edge case (double surrogate etc.) — try the other direction
            }
        }
        return text;
    }

    // ------------------------------------------------------------------
    // EXIF UserComment charset handling
    // ------------------------------------------------------------------

    /**
     * Decode an EXIF UserComment value honouring the EXIF charset markers
     * ("ASCII\0\0\0", "UNICODE\0\0") and raw UTF-16 BOMs.
     */
    public static String decodeUserComment(byte[] raw) {
        if (startsWith(raw, "UNICODE\0\0")) {                       // 9-byte marker
            return decodeReplace(raw, 9, StandardCharsets.UTF_16LE);
        }
        if (startsWith(raw, "UNICODE\0")) {                         // 8-byte variant
            return decodeReplace(raw, 8, StandardCharsets.UTF_16LE);
        }
        if (startsWith(raw, "ASCII\0")) {                           // 8-byte marker
            return decodeReplace(raw, 8, StandardCharsets.US_ASCII);
        }
        if (raw.length >= 2 && raw[0] == (byte) 0xFF && raw[1] == (byte) 0xFE) {
            return decodeReplace(raw, 2, StandardCharsets.UTF_16LE);
        }
        if (raw.length >= 2 && raw[0] == (byte) 0xFE && raw[1] == (byte) 0xFF) {
            return decodeReplace(raw, 2, StandardCharsets.UTF_16BE);
        }
        String utf8 = tryStrictUtf8(raw);
        if (utf8 != null) {
            return utf8;
        }
        return decodeReplace(raw, 0, StandardCharsets.UTF_16LE);
    }

    private static boolean startsWith(byte[] data, String marker) {
        byte[] m = marker.getBytes(StandardCharsets.US_ASCII);
        if (data.length < m.length) return false;
        for (int i = 0; i < m.length; i++) {
            if (data[i] != m[i]) return false;
        }
        return true;
    }

    private static String decodeReplace(byte[] raw, int offset, Charset cs) {
        CharsetDecoder decoder = cs.newDecoder();
        decoder.onMalformedInput(CodingErrorAction.REPLACE);
        decoder.onUnmappableCharacter(CodingErrorAction.REPLACE);
        try {
            return decoder.decode(ByteBuffer.wrap(raw, offset, raw.length - offset)).toString();
        } catch (CharacterCodingException e) {
            return "";
        }
    }

    /** Strict UTF-8 decode, or null when the bytes are not valid UTF-8 (Python: except UnicodeDecodeError). */
    private static String tryStrictUtf8(byte[] raw) {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder();
        decoder.onMalformedInput(CodingErrorAction.REPORT);
        decoder.onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            return decoder.decode(ByteBuffer.wrap(raw)).toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    // ------------------------------------------------------------------
    // Surrounding normalization
    // ------------------------------------------------------------------

    /** Strip BOMs/NULs (and any leaked EXIF marker word), then repair UTF-16 mojibake. */
    public static String normalize(String text) {
        if (text == null) {
            return text;
        }
        text = pyStrip(text);
        text = lstripChars(text, '\ufeff', '\ufffe');
        if (text.indexOf('\u0000') >= 0) {
            // NULs left over from a UTF-16 payload that was decoded as a
            // single-byte codec: dropping them recovers the ASCII text, but a
            // leaked "UNICODE"/"ASCII" marker word may remain in front.
            text = text.replace("\u0000", "");
            Matcher m = MARKER_RE.matcher(text);
            if (m.find()) {
                text = pyLstrip(text.substring(m.end()));
            }
        }
        return fixUtf16Mojibake(text);
    }

    private TextNormalizer() {
    }
}
