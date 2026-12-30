package com.pmfixagency.eloko.sdk;

import java.util.function.Consumer;

public interface Connectivity {
    boolean isOnline();

    void observe(Consumer<Boolean> listener);
}
