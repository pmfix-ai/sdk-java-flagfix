package com.pmfixagency.eloko.sdk;

public final class MemorySessionStore implements SessionStore {
    private StoredSession session;

    @Override
    public void save(StoredSession session) {
        this.session = session;
    }

    @Override
    public StoredSession load() {
        return session;
    }
}
