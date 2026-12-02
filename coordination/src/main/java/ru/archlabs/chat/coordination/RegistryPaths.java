package ru.archlabs.chat.coordination;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * ZooKeeper paths and the encoding of request keys as znode names.
 */
final class RegistryPaths {
    static final String NAMESPACE = "archlabs";
    static final String KEYS = "/keys";
    static final String SERVICES = "/services";
    static final String ELECTIONS = "/elections";
    static final String VOTE_PREFIX = "/vote-";
    private static final String SLASH = "/";

    private RegistryPaths() {
    }

    static String keyNode(String key) {
        String encoded =
                Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(key.getBytes(StandardCharsets.UTF_8));
        return KEYS + SLASH + encoded;
    }

    static String serviceNode(String id) {
        return SERVICES + SLASH + id;
    }

    static String electionNode(String keyPath) {
        return ELECTIONS + SLASH + keyPath.substring(KEYS.length() + 1);
    }
}
