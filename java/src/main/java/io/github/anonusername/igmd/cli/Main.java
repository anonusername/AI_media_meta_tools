package io.github.anonusername.igmd.cli;

import io.github.anonusername.igmd.FileParameters;
import io.github.anonusername.igmd.ImageGenerationMetadata;
import io.github.anonusername.igmd.archive.Archive;
import io.github.anonusername.igmd.archive.ArchiveReader;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * CLI mirroring python/find_extract_IGMD.py:
 *
 * <pre>
 *   --scan_dir <dir>  --dest_dir <dir>  [--log_non-igmd <file>]
 * </pre>
 *
 * <p>Loose images are copied with the source structure mirrored; CBZ/CBR
 * archives each get a subdirectory named after the archive (no extension,
 * "_-N" suffix when the name contains "merged"/"chapter"), and their
 * IGMD-containing members are extracted into it prefixed with the subdirectory
 * name. Archives run one worker per archive (the Python version uses a process
 * pool for this; Java's parser is thread-safe so a thread pool gives the same
 * split). With --log_non-igmd, files without IGMD are logged via exiftool.
 */
@Command(name = "igmd",
    description = "Scan a directory tree for images, CBZ and CBR archives containing "
        + "Image Generation Metadata (IGMD), and extract the files that carry it.",
    mixinStandardHelpOptions = true,
    version = "igmd 0.1.0")
public class Main implements Callable<Integer> {

    @Option(names = "--scan_dir", required = true,
        description = "Directory to scan for images, CBZ, and CBR files (walked recursively).")
    Path scanDir;

    @Option(names = "--dest_dir", required = true,
        description = "Directory to save extracted IGMD files (created if missing; must not be inside the scan directory).")
    Path destDir;

    @Option(names = "--log_non-igmd",
        description = "Optional log file to store exiftool metadata of non-IGMD files.")
    Path logNonIgmd;

    private static final Object LOG_LOCK = new Object();

    public static void main(String[] args) {
        int exitCode = new CommandLine(new Main()).execute(args);
        System.exit(exitCode);
    }

    @Override
    public Integer call() {
        debug("Starting the file processing.");
        if (!checkRequirements()) {
            return 1;
        }
        if (!validateDirectories()) {
            return 1;
        }
        try {
            processFiles(scanDir.toAbsolutePath().normalize(), destDir.toAbsolutePath().normalize());
        } catch (Exception e) {
            System.err.println("Error: " + e);
            return 1;
        }
        debug("Script execution completed.");
        return 0;
    }

    // ------------------------------------------------------------------
    // Mirrors of the Python module-level functions
    // ------------------------------------------------------------------

    private static void debug(String message) {
        System.out.println("[DEBUG] " + message);
    }

    /** Checks required modules and binaries (Python: aiofiles/rarfile/tqdm/PIL + exiftool). */
    private static boolean checkRequirements() {
        debug("Checking required modules and binaries.");
        try {
            Process process = new ProcessBuilder("exiftool", "-ver")
                .redirectErrorStream(true)
                .start();
            process.getInputStream().readAllBytes();
            process.waitFor();
        } catch (IOException e) {
            debug("ExifTool is not installed or not found in system PATH.");
            System.err.println("ExifTool is not installed or not found in system PATH.");
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return true;
    }

    private boolean validateDirectories() {
        debug("Validating directories.");
        if (!Files.isDirectory(scanDir)) {
            debug("Scan directory '" + scanDir + "' does not exist.");
            System.err.println("Scan directory '" + scanDir + "' does not exist.");
            return false;
        }
        try {
            if (!Files.exists(destDir)) {
                Files.createDirectories(destDir);
                debug("Created destination directory: " + destDir);
            }
            Path scanAbs = scanDir.toAbsolutePath().normalize();
            Path destAbs = destDir.toAbsolutePath().normalize();
            // commonpath(scan, dest) == scan only when dest is nested inside scan
            // (running the scan would then re-process its own output).
            if (destAbs.startsWith(scanAbs)) {
                debug("Destination directory cannot be inside the scan directory.");
                System.err.println("Destination directory cannot be inside the scan directory.");
                return false;
            }
            if (logNonIgmd != null) {
                Path logAbs = logNonIgmd.toAbsolutePath().normalize();
                if (logAbs.startsWith(scanAbs) || logAbs.startsWith(destAbs)) {
                    debug("Log file cannot be inside the scan or destination directories.");
                    System.err.println("Log file cannot be inside the scan or destination directories.");
                    return false;
                }
            }
        } catch (IOException e) {
            System.err.println("Error validating directories: " + e);
            return false;
        }
        return true;
    }

    private void processImage(Path filePath, Path destDir, Path scanDir) throws IOException {
        debug("Processing image: " + filePath);
        FileParameters fileParams = ImageGenerationMetadata.readMetadata(filePath);
        if (fileParams.hasMetadata()) {
            // Mirror the source directory structure.
            Path relPath = scanDir.relativize(filePath);
            Path destPath = destDir.resolve(relPath);
            if (destPath.getParent() != null) {
                Files.createDirectories(destPath.getParent());
            }
            debug("IGMD found. Saving to: " + destPath);
            Files.copy(filePath, destPath, StandardCopyOption.REPLACE_EXISTING);
        } else {
            debug("No IGMD found in: " + filePath);
        }
    }

    private void processArchive(Path filePath, Path destDir, Path scanDir) throws IOException {
        debug("Processing archive: " + filePath);
        boolean igmdFound = false;
        int extracted = 0;
        String fileName = stripExtension(filePath.getFileName().toString());

        Path relPath = scanDir.relativize(filePath);
        Path relDir = relPath.getParent() == null ? Path.of("") : relPath.getParent();
        Path base = relDir.toString().isEmpty()
            ? destDir.resolve(fileName)
            : destDir.resolve(relDir).resolve(fileName);

        // Determine if the folder name should be modified for merged or chapter archives.
        String lowerName = fileName.toLowerCase(Locale.ROOT);
        Path subDir;
        if (lowerName.contains("merged") || lowerName.contains("chapter")) {
            int count = 1;
            subDir = base.resolveSibling(fileName + "-" + count);
            while (Files.exists(subDir)) {
                count++;
                subDir = base.resolveSibling(fileName + "-" + count);
            }
        } else {
            subDir = base;
        }
        Files.createDirectories(subDir);

        List<String> imageNames = new ArrayList<>();
        try (Archive archive = ArchiveReader.open(filePath)) {
            for (String name : archive.names()) {
                if (isImageName(name)) {
                    imageNames.add(name);
                }
            }
            for (int i = 0; i < imageNames.size(); i++) {
                String name = imageNames.get(i);
                try {
                    byte[] content = archive.read(name);
                    if (ImageGenerationMetadata.readMetadataBytes(content).hasMetadata()) {
                        String outName = subDir.getFileName().toString() + "-" + entryBaseName(name);
                        Files.write(subDir.resolve(outName), content);
                        igmdFound = true;
                        extracted++;
                    }
                } catch (Exception e) {
                    debug("Error processing image " + name + " in archive: " + e);
                }
                if ((i + 1) % 500 == 0 || i + 1 == imageNames.size()) {
                    System.out.printf("[%s] %d/%d files scanned, %d with IGMD%n",
                        fileName, i + 1, imageNames.size(), extracted);
                }
            }
        }

        if (!igmdFound) {
            debug("No IGMD found in archive: " + filePath);
        }
    }

    private void processFiles(Path scanDir, Path destDir) throws Exception {
        debug("Starting scan in directory: " + scanDir);
        List<Path> imageFiles = new ArrayList<>();
        List<Path> archivePaths = new ArrayList<>();

        List<Path> allFiles = new ArrayList<>();
        try (var walk = Files.walk(scanDir)) {
            for (Path p : walk.filter(Files::isRegularFile).sorted().toList()) {
                allFiles.add(p);
            }
        }

        for (Path filePath : allFiles) {
            String name = filePath.getFileName().toString();
            int dot = name.lastIndexOf('.');
            String ext = dot >= 0 ? name.substring(dot + 1).toLowerCase(Locale.ROOT) : "";

            if (ext.equals("jpg") || ext.equals("jpeg") || ext.equals("png") || ext.equals("webp")) {
                imageFiles.add(filePath);
            } else if (ext.equals("cbz") || ext.equals("cbr")) {
                archivePaths.add(filePath);
                // Archives run in workers; running exiftool on the whole
                // container just logs archive-level tags.
                if (logNonIgmd != null) {
                    continue;
                }
            }

            if (logNonIgmd != null) {
                logNonIgmdFile(filePath);
            }
        }

        if (!archivePaths.isEmpty()) {
            runPerArchive(archivePaths, destDir, scanDir);
        }

        if (!imageFiles.isEmpty()) {
            int workers = Math.max(4, Math.min(16, Runtime.getRuntime().availableProcessors()));
            try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
                List<Future<?>> futures = new ArrayList<>();
                for (Path image : imageFiles) {
                    futures.add(pool.submit(() -> {
                        processImage(image, destDir, scanDir);
                        return null;
                    }));
                }
                for (Future<?> future : futures) {
                    await(future);
                }
            }
        }
        debug("Completed scanning and processing files.");
    }

    /** One worker per archive (Python: ProcessPoolExecutor, max(4, min(16, cpu)) workers). */
    private void runPerArchive(List<Path> archivePaths, Path destDir, Path scanDir) throws Exception {
        if (archivePaths.size() == 1) {
            // Skip the worker-spawn cost for a lone archive.
            processArchive(archivePaths.get(0), destDir, scanDir);
            return;
        }
        int workers = Math.max(4, Math.min(16, Runtime.getRuntime().availableProcessors()));
        try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
            List<Future<?>> futures = new ArrayList<>();
            for (Path archive : archivePaths) {
                futures.add(pool.submit(() -> {
                    processArchive(archive, destDir, scanDir);
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                await(future);
            }
        }
    }

    private static void await(Future<?> future) throws Exception {
        try {
            future.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new Exception(cause);
        }
    }

    private void logNonIgmdFile(Path filePath) {
        debug("Checking for IGMD in file: " + filePath);
        if (!ImageGenerationMetadata.containsImageGenerationMetadata(filePath)) {
            List<String> command = List.of(
                "exiftool", "-FileName", "-Parameters", "-Prompt", "-UserComment", "-Model",
                "-Lora", "-cfg scale", "-seed", "-NegativePrompt", "-ModelHash", filePath.toString());
            try {
                Process process = new ProcessBuilder(command).start();
                byte[] stdout = process.getInputStream().readAllBytes();
                byte[] stderr = process.getErrorStream().readAllBytes();
                int returnCode = process.waitFor();
                if (returnCode == 0) {
                    debug("Logging non-IGMD metadata for file: " + filePath);
                    synchronized (LOG_LOCK) {
                        Files.writeString(logNonIgmd, new String(stdout) + "\n",
                            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                    }
                } else {
                    debug("ExifTool error on file " + filePath + ": " + new String(stderr));
                    System.err.println("ExifTool error: " + new String(stderr));
                }
            } catch (Exception e) {
                System.err.println("ExifTool error: " + e);
            }
        }
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private static boolean isImageName(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return lower.endsWith(".jpg") || lower.endsWith(".jpeg")
            || lower.endsWith(".png") || lower.endsWith(".webp");
    }

    private static String entryBaseName(String name) {
        int slash = Math.max(name.lastIndexOf('/'), name.lastIndexOf('\\'));
        return slash >= 0 ? name.substring(slash + 1) : name;
    }

    private static String stripExtension(String name) {
        int dot = name.lastIndexOf('.');
        return dot > 0 ? name.substring(0, dot) : name;
    }
}
