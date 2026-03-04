package com.example.hazelcastcrud.service;

import com.example.hazelcastcrud.model.Item;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Service
public class CacheService {

    private static final String MAP_NAME = "items";

    private final HazelcastInstance hazelcastInstance;

    @Autowired
    public CacheService(HazelcastInstance hazelcastInstance) {
        this.hazelcastInstance = hazelcastInstance;
    }

    /**
     * CREATE – stores a new item; returns empty if the key already exists.
     */
    public Optional<Item> create(String key, Item item) {
        IMap<String, Item> map = hazelcastInstance.getMap(MAP_NAME);
        if (map.containsKey(key)) {
            return Optional.empty();   // key already taken
        }
        item.setId(key);
        item.setCreatedAt(LocalDateTime.now());
        item.setUpdatedAt(item.getCreatedAt());
        map.put(key, item);
        return Optional.of(item);
    }

    /**
     * READ – retrieves one item by key.
     */
    public Optional<Item> get(String key) {
        IMap<String, Item> map = hazelcastInstance.getMap(MAP_NAME);
        return Optional.ofNullable(map.get(key));
    }

    /**
     * READ ALL – returns every entry in the map.
     */
    public Map<String, Item> getAll() {
        IMap<String, Item> map = hazelcastInstance.getMap(MAP_NAME);
        return new HashMap<>(map);
    }

    /**
     * UPDATE – replaces an existing item; returns empty if key not found.
     */
    public Optional<Item> update(String key, Item item) {
        IMap<String, Item> map = hazelcastInstance.getMap(MAP_NAME);
        if (!map.containsKey(key)) {
            return Optional.empty();
        }
        Item existing = map.get(key);
        item.setId(key);
        item.setCreatedAt(existing.getCreatedAt());   // keep original creation time
        item.setUpdatedAt(LocalDateTime.now());
        map.put(key, item);
        return Optional.of(item);
    }

    /**
     * DELETE – removes an item; returns false if not found.
     */
    public boolean delete(String key) {
        IMap<String, Item> map = hazelcastInstance.getMap(MAP_NAME);
        return map.remove(key) != null;
    }

    /**
     * DELETE ALL – clears the entire map.
     */
    public void deleteAll() {
        hazelcastInstance.getMap(MAP_NAME).clear();
    }
}
