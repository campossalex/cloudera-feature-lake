package io.featurelake.flink.http;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;

/**
 * Dotted paths into JSON: {@code properties.vip_tier}, {@code Owner.Name}, {@code items[0].id},
 * and for record lists {@code data.orders.edges[*].node}. A segment may hold dots only as
 * separators; keys with dots are not supported.
 */
public final class JsonPaths {
    private JsonPaths() {}

    /** The node at the path, or null. An empty path is the node itself. */
    public static JsonNode get(JsonNode root, String path) {
        List<JsonNode> all = getAll(root, path);
        return all.isEmpty() ? null : all.get(0);
    }

    /** Every node the path reaches; {@code [*]} fans out over an array. */
    public static List<JsonNode> getAll(JsonNode root, String path) {
        List<JsonNode> cur = new ArrayList<>();
        if (root == null) return cur;
        cur.add(root);
        if (path == null || path.isEmpty()) return cur;
        for (String seg : path.split("\\.")) {
            String key = seg;
            List<String> idx = new ArrayList<>();
            int b = seg.indexOf('[');
            if (b >= 0) {
                key = seg.substring(0, b);
                for (String part : seg.substring(b).split("\\]")) {
                    if (part.startsWith("[")) idx.add(part.substring(1));
                }
            }
            List<JsonNode> next = new ArrayList<>();
            for (JsonNode n : cur) {
                JsonNode v = key.isEmpty() ? n : n.get(key);
                if (v == null || v.isNull() || v.isMissingNode()) continue;
                List<JsonNode> vs = new ArrayList<>();
                vs.add(v);
                for (String i : idx) {
                    List<JsonNode> out = new ArrayList<>();
                    for (JsonNode x : vs) {
                        if (!x.isArray()) continue;
                        if (i.equals("*")) x.forEach(out::add);
                        else {
                            JsonNode e = x.get(Integer.parseInt(i.trim()));
                            if (e != null) out.add(e);
                        }
                    }
                    vs = out;
                }
                next.addAll(vs);
            }
            cur = next;
            if (cur.isEmpty()) break;
        }
        return cur;
    }

    /** The records of a response: the array at the path (flattened), or the one object there. */
    public static List<JsonNode> records(JsonNode root, String path) {
        List<JsonNode> out = new ArrayList<>();
        for (JsonNode n : getAll(root, path)) {
            if (n.isArray()) n.forEach(out::add);
            else if (n.isObject()) out.add(n);
        }
        return out;
    }

    /** The text of a scalar node, or null for null, missing, an object or an array. */
    public static String text(JsonNode n) {
        if (n == null || n.isNull() || n.isMissingNode() || n.isContainerNode()) return null;
        return n.asText();
    }

    /** Set a dotted path (object keys only) in an object, creating objects on the way.
     *  A Long is written as a JSON number (offset, page), anything else as a string (cursors). */
    public static void set(ObjectNode root, String path, Object value) {
        String[] segs = path.split("\\.");
        ObjectNode cur = root;
        for (int i = 0; i < segs.length - 1; i++) {
            JsonNode n = cur.get(segs[i]);
            if (!(n instanceof ObjectNode)) {
                n = JsonNodeFactory.instance.objectNode();
                cur.set(segs[i], n);
            }
            cur = (ObjectNode) n;
        }
        String last = segs[segs.length - 1];
        if (value instanceof Long) cur.put(last, (Long) value);
        else cur.put(last, value == null ? null : value.toString());
    }

    static ArrayNode emptyArray() {
        return JsonNodeFactory.instance.arrayNode();
    }
}
