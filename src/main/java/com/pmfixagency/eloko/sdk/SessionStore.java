package com.pmfixagency.eloko.sdk;

/** File d'événements et identité. Même rôle que {@code StorageAdapter} du SDK TypeScript. */
public interface SessionStore {
    void save(StoredSession session);

    StoredSession load();
}
