package ru.archlabs.chat.api;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import ru.archlabs.chat.coordination.ChatServiceNode;
import ru.archlabs.chat.coordination.KeyRegistry;

final class FakeKeyRegistry implements KeyRegistry {
    private final Map<String, String> owners = new HashMap<String, String>();
    private final List<ChatServiceNode> nodes = new ArrayList<ChatServiceNode>();
    private final List<String> created = new ArrayList<String>();
    private final List<String> deleted = new ArrayList<String>();
    private String eventualOwner;
    private int pollsBeforeOwner;
    private int polls;

    Map<String, String> owners() {
        return owners;
    }

    List<ChatServiceNode> nodes() {
        return nodes;
    }

    List<String> created() {
        return created;
    }

    List<String> deleted() {
        return deleted;
    }

    void eventualOwner(String value) {
        eventualOwner = value;
    }

    void pollsBeforeOwner(int value) {
        pollsBeforeOwner = value;
    }

    @Override
    public Optional<String> owner(String key) {
        polls++;
        if (eventualOwner != null && polls >= pollsBeforeOwner) {
            return Optional.of(eventualOwner);
        }
        return Optional.ofNullable(owners.get(key));
    }

    @Override
    public boolean createKey(String key) {
        created.add(key);
        return !owners.containsKey(key);
    }

    @Override
    public boolean deletePendingKey(String key) {
        deleted.add(key);
        return !owners.containsKey(key);
    }

    @Override
    public List<ChatServiceNode> services(Collection<String> serviceIds) {
        return nodes.stream().filter(node -> serviceIds.contains(node.id())).toList();
    }

    @Override
    public void close() {
    }
}
