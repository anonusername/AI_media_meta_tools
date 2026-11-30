package io.github.anonusername.igmd;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Shared Jackson mapper and JSON-to-POJO conversion helpers. */
public final class JsonUtil {

    public static final ObjectMapper MAPPER = new ObjectMapper();

    /** JSON array of objects → List&lt;Map&gt; (the Python list-of-dicts shape, e.g. Civitai resources). */
    public static List<Map<String, Object>> toMapList(JsonNode array) {
        List<Map<String, Object>> out = new ArrayList<>();
        if (array == null || !array.isArray()) {
            return out;
        }
        for (JsonNode element : array) {
            if (element.isObject()) {
                Map<String, Object> map = new LinkedHashMap<>();
                Iterator<Map.Entry<String, JsonNode>> it = element.fields();
                while (it.hasNext()) {
                    Map.Entry<String, JsonNode> e = it.next();
                    map.put(e.getKey(), toAny(e.getValue()));
                }
                out.add(map);
            }
        }
        return out;
    }

    /** Convert a JSON node into plain Java values (String/Long/Double/Boolean/List/Map/null). */
    public static Object toAny(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        if (node.isTextual()) {
            return node.asText();
        }
        if (node.isIntegralNumber()) {
            return node.asLong();
        }
        if (node.isFloatingPointNumber()) {
            return node.asDouble();
        }
        if (node.isBoolean()) {
            return node.asBoolean();
        }
        if (node.isArray()) {
            List<Object> list = new ArrayList<>();
            for (JsonNode child : node) {
                list.add(toAny(child));
            }
            return list;
        }
        if (node.isObject()) {
            Map<String, Object> map = new LinkedHashMap<>();
            Iterator<Map.Entry<String, JsonNode>> it = node.fields();
            while (it.hasNext()) {
                Map.Entry<String, JsonNode> e = it.next();
                map.put(e.getKey(), toAny(e.getValue()));
            }
            return map;
        }
        return node.toString();
    }

    private JsonUtil() {
    }
}
