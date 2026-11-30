package io.github.anonusername.igmd.io;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Manual EXIF walker — no image library involved.
 *
 * <p>Locates the EXIF payload (JPEG APP1 segment starting "Exif\0\0", or the
 * RIFF "EXIF" chunk of a WebP), then walks the TIFF IFDs to find the
 * UserComment tag (0x9286) in the corpus-fixed order
 * <b>Exif sub-IFD → IFD1 → IFD0</b>. Both little-endian ("II") and
 * big-endian ("MM") TIFF byte orders are handled. Returns the raw bytes with
 * trailing NULs intact, or null.
 */
public final class ManualExifReader implements ExifUserCommentReader {

    private static final int USER_COMMENT_TAG = 0x9286;
    private static final int EXIF_SUBIFD_TAG = 0x8769;

    @Override
    public byte[] readUserComment(byte[] data) {
        if (data == null || data.length < 12) {
            return null;
        }
        if (isAscii(data, 0, "RIFF") && isAscii(data, 8, "WEBP")) {
            return webp(data);
        }
        return jpeg(data);
    }

    /** WebP: RIFF container — walk chunks until the "EXIF" chunk. */
    private static byte[] webp(byte[] data) {
        int pos = 12;
        while (pos + 8 <= data.length) {
            String id = new String(data, pos, 4, StandardCharsets.US_ASCII);
            int size = u32le(data, pos + 4);
            int body = pos + 8;
            if (size < 0 || body + size > data.length) {
                break;
            }
            if (id.equals("EXIF")) {
                return tiff(Arrays.copyOfRange(data, body, body + size));
            }
            pos = body + (size + 1) & ~1;   // chunk data is padded to even length
        }
        return null;
    }

    /** JPEG: walk markers until an APP1 ("Exif\0\0") segment. */
    private static byte[] jpeg(byte[] data) {
        int i = 2;
        while (i + 4 <= data.length) {
            if (data[i] != (byte) 0xFF) {
                i++;
                continue;
            }
            int marker = data[i + 1] & 0xFF;
            if (marker == 0xD9 || marker == 0xDA) {
                break;                       // EOI / start of scan data
            }
            if (marker == 0x00 || (marker >= 0x01 && marker <= 0x1F)) {
                i += 2;                      // padding / standalone marker
                continue;
            }
            int segmentLength = ((data[i + 2] & 0xFF) << 8) | (data[i + 3] & 0xFF);
            int start = i + 4;
            if (marker == 0xE1 && start + 6 <= data.length
                && isAscii(data, start, "Exif") && data[start + 4] == 0 && data[start + 5] == 0) {
                return tiff(Arrays.copyOfRange(data, start + 6, data.length));
            }
            if (segmentLength < 2) {
                break;
            }
            // segmentLength includes the 2 length bytes: next = marker(2) + length
            i = i + 2 + segmentLength;
        }
        return null;
    }

    /** Parse the TIFF structure and return the first UserComment found (Exif sub-IFD → IFD1 → IFD0). */
    private static byte[] tiff(byte[] t) {
        if (t == null || t.length < 8) {
            return null;
        }
        boolean little = t[0] == 'I' && t[1] == 'I';
        if (!little && !(t[0] == 'M' && t[1] == 'M')) {
            return null;
        }
        long ifd0 = u32(t, 4, little);
        Long exifSub = tagLong(t, ifd0, EXIF_SUBIFD_TAG, little);
        Long ifd1 = nextIfd(t, ifd0, little);
        long[] candidates = {
            exifSub == null ? -1 : exifSub,
            ifd1 == null ? -1 : ifd1,
            ifd0,
        };
        for (long off : candidates) {
            if (off < 0) {
                continue;
            }
            byte[] comment = tagBytes(t, off, USER_COMMENT_TAG, little);
            if (comment != null && comment.length > 0) {
                return comment;
            }
        }
        return null;
    }

    private static Long nextIfd(byte[] t, long ifdOffset, boolean little) {
        int count = ifdCount(t, ifdOffset, little);
        if (count < 0) {
            return null;
        }
        long off = ifdOffset + 2 + (long) count * 12;
        if (off + 4 > t.length) {
            return null;
        }
        return u32(t, (int) off, little);
    }

    private static int ifdCount(byte[] t, long ifdOffset, boolean little) {
        if (ifdOffset < 2 || ifdOffset + 2 > t.length) {
            return -1;
        }
        return u16(t, (int) ifdOffset, little);
    }

    /** Read a LONG-valued tag (used for the Exif sub-IFD pointer). */
    private static Long tagLong(byte[] t, long ifdOffset, int tag, boolean little) {
        int count = ifdCount(t, ifdOffset, little);
        if (count < 0) {
            return null;
        }
        for (int i = 0; i < count; i++) {
            long e = ifdOffset + 2 + (long) i * 12;
            if (e + 12 > t.length) {
                return null;
            }
            if (u16(t, (int) e, little) != tag) {
                continue;
            }
            int type = u16(t, (int) e + 2, little);
            long total = (long) typeSize(type) * u32(t, (int) e + 4, little);
            if (total <= 4) {
                return u32(t, (int) e + 8, little);
            }
            long off = u32(t, (int) e + 8, little);
            if (off + 4 > t.length) {
                return null;
            }
            return u32(t, (int) off, little);
        }
        return null;
    }

    /** Read the raw byte payload of a tag (UserComment is ASCII type 2). */
    private static byte[] tagBytes(byte[] t, long ifdOffset, int tag, boolean little) {
        int count = ifdCount(t, ifdOffset, little);
        if (count < 0) {
            return null;
        }
        for (int i = 0; i < count; i++) {
            long e = ifdOffset + 2 + (long) i * 12;
            if (e + 12 > t.length) {
                return null;
            }
            if (u16(t, (int) e, little) != tag) {
                continue;
            }
            int type = u16(t, (int) e + 2, little);
            long countValue = u32(t, (int) e + 4, little);
            long total = (long) typeSize(type) * countValue;
            int off;
            if (total <= 4) {
                off = (int) e + 8;            // value stored inline, NUL-padded
            } else {
                long o = u32(t, (int) e + 8, little);
                if (o + total > t.length) {
                    return null;
                }
                off = (int) o;
            }
            if (off + total > t.length) {
                return null;
            }
            return Arrays.copyOfRange(t, off, off + (int) total);
        }
        return null;
    }

    private static int typeSize(int type) {
        return switch (type) {
            case 1, 2, 6, 7 -> 1;      // BYTE, ASCII, SBYTE, UNDEFINED
            case 3, 8 -> 2;            // SHORT, SSHORT
            case 4, 9, 11 -> 4;        // LONG, SLONG, FLOAT
            case 5, 10, 12 -> 8;       // RATIONAL, SRATIONAL, DOUBLE
            default -> 1;
        };
    }

    private static boolean isAscii(byte[] data, int off, String s) {
        if (off + s.length() > data.length) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            if (data[off + i] != s.charAt(i)) {
                return false;
            }
        }
        return true;
    }

    private static int u16(byte[] data, int off, boolean little) {
        int a = data[off] & 0xFF;
        int b = data[off + 1] & 0xFF;
        return little ? (a | (b << 8)) : ((a << 8) | b);
    }

    private static long u32(byte[] data, int off, boolean little) {
        long v = 0;
        for (int i = 3; i >= 0; i--) {
            v = (v << 8) | (data[off + i] & 0xFF);
        }
        // v holds the little-endian interpretation of data[off..off+4).
        return little ? v : Long.reverseBytes(v) >> 32;
    }

    private static int u32le(byte[] data, int off) {
        return (data[off] & 0xFF)
            | ((data[off + 1] & 0xFF) << 8)
            | ((data[off + 2] & 0xFF) << 16)
            | ((data[off + 3] & 0xFF) << 24);
    }
}
