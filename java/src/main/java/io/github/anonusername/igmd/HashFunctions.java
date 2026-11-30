package io.github.anonusername.igmd;

import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;

/**
 * Hashing utilities (1:1 port of the Python HashFunctions).
 *
 * <p>Model-hash convention: MD5 of the 64 KB read at offset 0x100000 (1 MB in),
 * first 8 hex chars — the value A1111 writes next to model names.
 */
public final class HashFunctions {

    public static String calculateHash(Path filePath) throws IOException {
        MessageDigest md5 = digest("MD5");
        try (RandomAccessFile f = new RandomAccessFile(filePath.toFile(), "r")) {
            f.seek(0x100000);
            byte[] buffer = new byte[0x10000];
            int read = f.read(buffer);
            if (read > 0) {
                md5.update(buffer, 0, read);
            }
        }
        return hex(md5.digest()).substring(0, 8);
    }

    public static String calculateSha256(Path filePath) throws IOException {
        MessageDigest sha256 = digest("SHA-256");
        try (InputStream in = Files.newInputStream(filePath)) {
            byte[] buffer = new byte[4096];
            int r;
            while ((r = in.read(buffer)) != -1) {
                sha256.update(buffer, 0, r);
            }
        }
        return hex(sha256.digest());
    }

    /** MD5/SHA-256 are guaranteed by the JLS, so this never throws in practice. */
    private static MessageDigest digest(String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("Missing digest algorithm: " + algorithm, e);
        }
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    private HashFunctions() {
    }
}
