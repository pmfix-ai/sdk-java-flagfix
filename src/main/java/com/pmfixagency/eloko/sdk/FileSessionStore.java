package com.pmfixagency.eloko.sdk;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public final class FileSessionStore implements SessionStore {
    private final Path file;
    private final ObjectMapper mapper = new ObjectMapper();

    public FileSessionStore(Path file) {
        this.file = file;
    }

    @Override
    public void save(StoredSession session) {
        try {
            Path parent = file.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            mapper.writeValue(file.toFile(), session);
        } catch (IOException error) {
            throw new IllegalStateException(error);
        }
    }

    @Override
    public StoredSession load() {
        if (!Files.exists(file)) {
            return null;
        }
        try {
            return mapper.readValue(file.toFile(), StoredSession.class);
        } catch (IOException error) {
            throw new IllegalStateException(error);
        }
    }
}
