package io.github.anonusername.igmd;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/** File discovery utilities (1:1 port of the Python MetadataScanner). */
public final class MetadataScanner {

    /**
     * Collect files whose names end with any of the comma-separated extensions
     * (Python endswith semantics, extension includes the dot). Duplicates are
     * kept exactly as in the Python version (one pass per extension).
     */
    public static List<Path> getFiles(Path directory, String extensions, Set<String> ignoreFiles,
                                      boolean recursive, List<Path> excludePaths) throws IOException {
        List<Path> files = new ArrayList<>();
        for (String extension : extensions.split(",")) {
            if (recursive) {
                List<Path> all = new ArrayList<>();
                try (Stream<Path> walk = Files.walk(directory)) {
                    for (Path p : walk.filter(Files::isRegularFile).toList()) {
                        all.add(p);
                    }
                }
                for (Path file : all) {
                    if (isExcluded(file.getParent(), excludePaths)) {
                        continue;
                    }
                    if (file.getFileName().toString().endsWith(extension)) {
                        files.add(file);
                    }
                }
            } else {
                try (var ds = Files.newDirectoryStream(directory)) {
                    for (Path file : ds) {
                        if (Files.isRegularFile(file) && file.getFileName().toString().endsWith(extension)) {
                            files.add(file);
                        }
                    }
                }
            }
        }
        if (ignoreFiles != null && !ignoreFiles.isEmpty()) {
            Set<String> ignore = new HashSet<>(ignoreFiles);
            files.removeIf(f -> ignore.contains(f.toString()));
        }
        return files;
    }

    /** Returns the first file that matches the given extensions and criteria. */
    public static Path get_file(Path directory, String extensions, Set<String> ignoreFiles,
                                boolean recursive, List<Path> excludePaths) throws IOException {
        List<Path> files = getFiles(directory, extensions, ignoreFiles, recursive, excludePaths);
        return files.isEmpty() ? null : files.get(0);
    }

    /** Read metadata for every file; a failing file is printed and skipped. */
    public static List<FileParameters> scan(List<Path> files) {
        List<FileParameters> scannedFiles = new ArrayList<>();
        for (Path filePath : files) {
            try {
                scannedFiles.add(ImageGenerationMetadata.readMetadata(filePath));
            } catch (Exception e) {
                System.out.println("Error scanning " + filePath + ": " + e);
            }
        }
        return scannedFiles;
    }

    private static boolean isExcluded(Path root, List<Path> excludePaths) {
        if (excludePaths == null || excludePaths.isEmpty() || root == null) {
            return false;
        }
        String s = root.toString();
        for (Path p : excludePaths) {
            if (s.startsWith(p.toString())) {
                return true;
            }
        }
        return false;
    }

    private MetadataScanner() {
    }
}
