package sn.pmfix.flagfix.sdk;

import java.util.function.Consumer;

public final class AlwaysOnline implements Connectivity {
    @Override
    public boolean isOnline() {
        return true;
    }

    @Override
    public void observe(Consumer<Boolean> listener) {
        listener.accept(true);
    }
}
