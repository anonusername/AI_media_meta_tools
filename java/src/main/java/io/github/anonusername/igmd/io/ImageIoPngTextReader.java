package io.github.anonusername.igmd.io;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.metadata.IIOMetadata;
import javax.imageio.stream.ImageInputStream;

import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/**
 * A/B candidate (Phase 3): PNG text chunks via the JDK built-in ImageIO PNG
 * reader (TwelveMonkeys ships no PNG plugin — it explicitly delegates PNG to
 * the JDK). {@code getImageMetadata(0)} collects the text chunks without
 * decoding the scanlines; chunk order is preserved.
 *
 * <p>Gotcha found in A/B testing: the text entries appear in the PNG-specific
 * {@code javax_imageio_png_1.0} tree ({@code tEXt}/{@code zTXt}/{@code iTXt}
 * containers with keyword/value entry nodes) only when the input is seekable —
 * a forward-only {@code setInput} drops them — and for some files the standard
 * {@code javax_imageio_1.0} "Text" tree is absent entirely. Both trees are
 * collected, PNG-specific first.
 *
 * <p>Output matches {@link ManualPngTextReader}: lowercased keys, raw values,
 * chunk order (LinkedHashMap).
 */
public final class ImageIoPngTextReader implements PngTextReader {

    /** ImageReader is stateful (setInput) and not thread-safe: one per worker thread. */
    private static final ThreadLocal<ImageReader> READER = ThreadLocal.withInitial(() -> {
        var it = ImageIO.getImageReadersByFormatName("png");
        if (!it.hasNext()) {
            throw new IllegalStateException("No ImageIO PNG reader on this JDK");
        }
        return it.next();
    });

    @Override
    public Map<String, String> readTextChunks(byte[] pngData) {
        Map<String, String> out = new LinkedHashMap<>();
        ImageReader reader = READER.get();
        try (ImageInputStream iis = ImageIO.createImageInputStream(new ByteArrayInputStream(pngData))) {
            if (iis == null) {
                return out;
            }
            // Plain setInput: the stream must stay seekable or the PNG-specific
            // metadata tree loses its text entries (verified empirically).
            reader.setInput(iis);
            IIOMetadata meta = reader.getImageMetadata(0);
            for (String format : meta.getMetadataFormatNames()) {
                Node tree = meta.getAsTree(format);
                if (tree == null) {
                    continue;
                }
                if (format.equals("javax_imageio_png_1.0")) {
                    collectPngEntries(tree, out);
                } else if (format.equals("javax_imageio_1.0")) {
                    collectStandardText(tree, out);
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // Mirrors the manual walker: unreadable PNG yields an empty map,
            // the caller then falls back to the next source / Unknown.
        }
        return out;
    }

    /** PNG-specific tree: root children tEXt/zTXt/iTXt, their *Entry children carry keyword/value. */
    private static void collectPngEntries(Node root, Map<String, String> out) {
        NodeList containers = root.getChildNodes();
        for (int i = 0; i < containers.getLength(); i++) {
            Node container = containers.item(i);
            String name = container.getNodeName();
            if (!name.equals("tEXt") && !name.equals("zTXt") && !name.equals("iTXt")) {
                continue;
            }
            NodeList entries = container.getChildNodes();
            for (int j = 0; j < entries.getLength(); j++) {
                addEntry(entries.item(j), out);
            }
        }
    }

    /** Standard tree: Text container, TextEntry children carry keyword/value/encoding. */
    private static void collectStandardText(Node node, Map<String, String> out) {
        if ("Text".equals(node.getNodeName())) {
            NodeList entries = node.getChildNodes();
            for (int i = 0; i < entries.getLength(); i++) {
                addEntry(entries.item(i), out);
            }
            return;
        }
        NodeList children = node.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            collectStandardText(children.item(i), out);
        }
    }

    private static void addEntry(Node entry, Map<String, String> out) {
        NamedNodeMap attrs = entry.getAttributes();
        if (attrs == null) {
            return;
        }
        Node key = attrs.getNamedItem("keyword");
        Node value = attrs.getNamedItem("value");
        if (key != null && value != null && key.getNodeValue() != null) {
            out.put(key.getNodeValue().toLowerCase(java.util.Locale.ROOT), value.getNodeValue());
        }
    }
}
