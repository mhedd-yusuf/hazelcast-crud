package com.example.hazelcastcrud.controller;

import com.example.hazelcastcrud.model.Item;
import com.example.hazelcastcrud.service.CacheService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/cache")
public class CacheController {

    private final CacheService cacheService;

    @Autowired
    public CacheController(CacheService cacheService) {
        this.cacheService = cacheService;
    }

    // ------------------------------------------------------------------ CREATE
    @PostMapping("/{key}")
    public ResponseEntity<?> create(@PathVariable(name = "key") String key,
                                    @RequestBody Item item) {
        return cacheService.create(key, item)
                .<ResponseEntity<?>>map(created -> ResponseEntity.status(HttpStatus.CREATED).body(created))
                .orElse(ResponseEntity.status(HttpStatus.CONFLICT)
                        .body("Key '" + key + "' already exists. Use PUT to update."));
    }

    // ------------------------------------------------------------------ READ ONE
    @GetMapping("/{key}")
    public ResponseEntity<Item> get(@PathVariable String key) {
        return cacheService.get(key)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    // ------------------------------------------------------------------ READ ALL
    @GetMapping
    public ResponseEntity<Map<String, Item>> getAll() {
        return ResponseEntity.ok(cacheService.getAll());
    }

    // ------------------------------------------------------------------ UPDATE
    @PutMapping("/{key}")
    public ResponseEntity<?> update(@PathVariable String key,
                                    @RequestBody Item item) {
        return cacheService.update(key, item)
                .<ResponseEntity<?>>map(ResponseEntity::ok)
                .orElse(ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body("Key '" + key + "' not found. Use POST to create."));
    }

    // ------------------------------------------------------------------ DELETE ONE
    @DeleteMapping("/{key}")
    public ResponseEntity<String> delete(@PathVariable String key) {
        if (cacheService.delete(key)) {
            return ResponseEntity.ok("Deleted key: " + key);
        }
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body("Key '" + key + "' not found.");
    }

    // ------------------------------------------------------------------ DELETE ALL
    @DeleteMapping
    public ResponseEntity<String> deleteAll() {
        cacheService.deleteAll();
        return ResponseEntity.ok("All entries deleted.");
    }
}
