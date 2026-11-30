package io.github.anonusername.igmd;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** .ckpt / .safetensors discovery + hashing (1:1 port of the Python ModelScanner). */
public final class ModelScanner {

    public static List<Map<String, Object>> scan(Path directory) throws IOException {
        List<Map<String, Object>> models = new ArrayList<>();
        List<Path> all = new ArrayList<>();
        try (var walk = Files.walk(directory)) {
            for (Path p : walk.filter(Files::isRegularFile).toList()) {
                all.add(p);
            }
        }
        for (Path filePath : all) {
            String filename = filePath.getFileName().toString();
            if (filename.endsWith(".ckpt") || filename.endsWith(".safetensors")) {
                String relativePath = directory.relativize(filePath).toString();
                String fileHash = null;
                try {
                    fileHash = HashFunctions.calculateHash(filePath);
                } catch (Exception e) {
                    System.out.println("Error hashing " + filePath + ": " + e);
                }
                Map<String, Object> model = new LinkedHashMap<>();
                model.put("path", relativePath);
                model.put("filename", filename.substring(0, filename.lastIndexOf('.')));
                model.put("hash", fileHash);
                model.put("is_local", true);
                models.add(model);
            }
        }
        return models;
    }

    private ModelScanner() {
    }
}
