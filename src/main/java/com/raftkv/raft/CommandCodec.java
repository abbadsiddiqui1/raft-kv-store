package com.raftkv.raft;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Encodes/decodes the plain-text commands that travel through the Raft log,
 * e.g. "SET <base64 key> <base64 value>" or "DEL <base64 key>". Base64
 * avoids keys/values containing spaces or newlines from corrupting the
 * command format. Used both when a client write is turned into a log entry
 * (KvController) and when a committed entry is applied to the state machine
 * (KeyValueStore.applyCommand).
 */
public final class CommandCodec {

    private CommandCodec() {}

    public record Command(String op, String key, String value) {}

    public static String encodeSet(String key, String value) {
        return "SET " + encodeB64(key) + " " + encodeB64(value);
    }

    public static String encodeDelete(String key) {
        return "DEL " + encodeB64(key);
    }

    public static Command decode(String command) {
        String[] parts = command.split(" ", 3);
        return switch (parts[0]) {
            case "SET" -> new Command("SET", decodeB64(parts[1]), decodeB64(parts[2]));
            case "DEL" -> new Command("DEL", decodeB64(parts[1]), null);
            default -> throw new IllegalArgumentException("Unknown command: " + command);
        };
    }

    private static String encodeB64(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String decodeB64(String s) {
        return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8);
    }
}
