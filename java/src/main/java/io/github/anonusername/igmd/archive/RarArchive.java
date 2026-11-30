package io.github.anonusername.igmd.archive;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.github.junrar.exception.RarException;
import com.github.junrar.rarfile.FileHeader;

/**
 * CBR = RAR. Dispatched on the magic bytes:
 * <ul>
 *   <li>{@code Rar!\x1A\x07\x00} (RAR4) → junrar {@code com.github.junrar.Archive}
 *       (fully qualified: it clashes with our own {@link Archive} interface).</li>
 *   <li>{@code Rar!\x1A\x07\x01\x00} (RAR5) → unrar5j (pure Java, Apache-2.0).
 *       junrar 7.5.x is RAR4-only and Commons Compress ships RAR5 headers without
 *       a decompressor. unrar5j's public {@code extract()} API handles solid and
 *       multi-volume archives, so we extract to a temp dir and serve bytes from
 *       there (temp dir removed on close).</li>
 * </ul>
 */
final class RarArchive implements Archive {

    /** RAR4: random access per entry via junrar. */
    static final class Rar4 implements Archive {
        private final com.github.junrar.Archive rar;

        Rar4(Path path) throws IOException {
            try {
                this.rar = new com.github.junrar.Archive(path.toFile());
            } catch (RarException | IOException e) {
                throw new IOException("Failed to open RAR4 archive: " + path, e);
            }
        }

        @Override
        public List<String> names() {
            List<String> out = new ArrayList<>();
            for (FileHeader header : rar.getFileHeaders()) {
                if (!header.isDirectory()) {
                    out.add(header.getFileName());
                }
            }
            return out;
        }

        @Override
        public byte[] read(String name) throws IOException {
            for (FileHeader header : rar.getFileHeaders()) {
                if (!header.isDirectory() && header.getFileName().equals(name)) {
                    try (InputStream in = rar.getInputStream(header)) {
                        return in.readAllBytes();
                    }
                }
            }
            throw new IOException("No such archive entry: " + name);
        }

        @Override
        public void close() throws IOException {
            rar.close();
        }
    }

    /** RAR5: unrar5j extract-to-temp-dir, then serve entries from disk. */
    static final class Rar5 implements Archive {
        private final Path tmpDir;
        private final Map<String, Path> files;

        Rar5(Path path) throws IOException {
            Path dir;
            try {
                dir = Files.createTempDirectory("igmd-rar5-");
            } catch (IOException e) {
                throw new IOException("Failed to create temp dir for RAR5 extraction: " + path, e);
            }
            be.stef.rar5.Rar5Extractor.showProgress = false;
            be.stef.rar.ExtractionResult result =
                    be.stef.rar.Unrar5j.extract(path.toString(), dir.toString(), null);
            if (result == null || (result.successCount == 0 && result.errorCount == 0)) {
                deleteRecursively(dir);
                throw new IOException("Failed to open RAR5 archive: " + path);
            }
            Map<String, Path> map = new LinkedHashMap<>();
            try (Stream<Path> walk = Files.walk(dir)) {
                for (Path p : (Iterable<Path>) walk::iterator) {
                    if (Files.isRegularFile(p)) {
                        String name = dir.relativize(p).toString().replace(java.io.File.separatorChar, '/');
                        map.put(name, p);
                    }
                }
            }
            if (result.errorCount > 0 && map.isEmpty()) {
                deleteRecursively(dir);
                throw new IOException("RAR5 extraction failed entirely: " + path);
            }
            this.tmpDir = dir;
            this.files = Collections.unmodifiableMap(map);
        }

        @Override
        public List<String> names() {
            return new ArrayList<>(files.keySet());
        }

        @Override
        public byte[] read(String name) throws IOException {
            Path p = files.get(name);
            if (p == null) {
                throw new IOException("No such archive entry: " + name);
            }
            return Files.readAllBytes(p);
        }

        @Override
        public void close() throws IOException {
            deleteRecursively(tmpDir);
        }

        private static void deleteRecursively(Path dir) throws IOException {
            if (!Files.exists(dir)) {
                return;
            }
            try (Stream<Path> walk = Files.walk(dir)) {
                for (Path p : (Iterable<Path>) walk.sorted(java.util.Comparator.reverseOrder())::iterator) {
                    Files.deleteIfExists(p);
                }
            }
        }
    }

    private final Archive delegate;

    RarArchive(Path path) throws IOException {
        // Phase 3 A/B override: -Digmd.rar=auto (default) | junrar | unrar5j
        String force = System.getProperty("igmd.rar", "auto");
        if (!"auto".equals(force)) {
            this.delegate = "unrar5j".equals(force) ? new Rar5(path) : new Rar4(path);
            return;
        }
        byte[] head = new byte[8];
        int n = 0;
        try (InputStream in = Files.newInputStream(path)) {
            while (n < head.length) {
                int r = in.read(head, n, head.length - n);
                if (r < 0) {
                    break;
                }
                n += r;
            }
        }
        boolean rar5 = n >= 7 && head[0] == 'R' && head[1] == 'a' && head[2] == 'r' && head[3] == '!'
            && (head[4] & 0xFF) == 0x1A && (head[5] & 0xFF) == 0x07 && (head[6] & 0xFF) == 0x01;
        this.delegate = rar5 ? new Rar5(path) : new Rar4(path);
    }

    @Override
    public List<String> names() throws IOException {
        return delegate.names();
    }

    @Override
    public byte[] read(String name) throws IOException {
        return delegate.read(name);
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
