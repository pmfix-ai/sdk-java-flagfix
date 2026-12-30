package com.pmfixagency.eloko.sdk;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

public final class ManualConnectivity implements Connectivity {
    private volatile boolean online;
    private final CopyOnWriteArrayList<Consumer<Boolean>> listeners = new CopyOnWriteArrayList<>();

    public ManualConnectivity(boolean online) {
        this.online = online;
    }

    @Override
    public boolean isOnline() {
        return online;
    }

    public void setOnline(boolean online) {
        this.online = online;
        for (Consumer<Boolean> listener : listeners) {
            listener.accept(online);
        }
    }

    @Override
    public void observe(Consumer<Boolean> listener) {
        listeners.add(listener);
        listener.accept(online);
    }
}
