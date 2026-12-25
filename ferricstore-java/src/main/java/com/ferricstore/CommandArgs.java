package com.ferricstore;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

final class CommandArgs {
    private CommandArgs() {}

    static List<Object> args(Object... values) {
        List<Object> args = new ArrayList<>(values.length);
        for (Object value : values) {
            args.add(value);
        }
        return args;
    }

    static void append(List<Object> args, String name, Object value) {
        if (value == null) {
            return;
        }
        if (value instanceof String text && text.isEmpty()) {
            return;
        }
        args.add(name);
        args.add(value);
    }

    static void appendBool(List<Object> args, String name, Boolean value) {
        if (value != null) {
            args.add(name);
            args.add(value ? "true" : "false");
        }
    }

    static void appendEncoded(List<Object> args, String name, Codec codec, Object value) {
        if (value != null) {
            args.add(name);
            args.add(Encoded.of(codec, value));
        }
    }

    static void appendNamedValues(
            List<Object> args, Codec codec, Map<String, ?> values, Map<String, String> valueRefs) {
        if (values != null) {
            values.forEach(
                    (name, value) -> {
                        args.add("VALUE");
                        args.add(name);
                        args.add(Encoded.of(codec, value));
                    });
        }
        if (valueRefs != null) {
            valueRefs.forEach(
                    (name, ref) -> {
                        args.add("VALUE_REF");
                        args.add(name);
                        args.add(ref);
                    });
        }
    }

    static void appendMutationFields(List<Object> args, FlowMutationFields fields) {
        FlowMutationFields effective = fields == null ? FlowMutationFields.empty() : fields;
        appendEntries(args, "ATTRIBUTE_MERGE", effective.attributesMerge());
        appendNames(args, "ATTRIBUTE_DELETE", effective.attributesDelete());
        appendEntries(args, "STATE_META", effective.stateMeta());
        appendNames(args, "DROP_VALUE", effective.dropValues());
        appendNames(args, "OVERRIDE_VALUE", effective.overrideValues());
    }

    static void appendEntries(List<Object> args, String option, Map<String, ?> entries) {
        if (entries != null) {
            entries.forEach(
                    (name, value) -> {
                        args.add(option);
                        args.add(name);
                        args.add(value);
                    });
        }
    }

    static void appendNames(List<Object> args, String option, List<String> names) {
        if (names != null) {
            names.forEach(
                    name -> {
                        args.add(option);
                        args.add(name);
                    });
        }
    }

    static void appendPayloadRead(List<Object> args, Boolean payload, Long maxBytes) {
        if (Boolean.FALSE.equals(payload)) {
            args.add("NOPAYLOAD");
            return;
        }
        if (Boolean.TRUE.equals(payload) || maxBytes != null) {
            args.add("PAYLOAD");
        }
        if (maxBytes != null) {
            args.add("MAXBYTES");
            args.add(maxBytes);
        }
    }

    static boolean ok(Object value) {
        if (value == null) {
            return false;
        }
        return "OK".equalsIgnoreCase(Resp.string(value)) || Boolean.TRUE.equals(value);
    }
}
