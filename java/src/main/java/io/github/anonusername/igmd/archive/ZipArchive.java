package io.github.anonusername.igmd.archive;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

/** CBZ = plain zip, via java.util.zip. */
final class ZipArchive implements Archive {

    private final ZipFile zip;

    ZipArchive(Path path) throws IOException {
        this.zip = new ZipFile(path.toFile());
    }

    @Override
    public List<String> names() {
        List<String> out = new ArrayList<>();
        for (Enumeration<? extends ZipEntry> e = zip.entries(); e.hasMoreElements(); ) {
            out.add(e.nextElement().getName());
        }
        return out;
    }

    @Override
    public byte[] read(String name) throws IOException {
        ZipEntry entry = zip.getEntry(name);
        if (entry == null) {
            throw new IOException("No such archive entry: " + name);
        }
        try (InputStream in = zip.getInputStream(entry)) {
            return in.readAllBytes();
        }
    }

    @Override
    public void close() throws IOException {
        zip.close();
    }
}
