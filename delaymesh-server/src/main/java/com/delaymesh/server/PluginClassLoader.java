// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;

/**
 * Loads the classes of a plugin. Its own ones come first, so that it can use other versions of
 * libraries than the server. What the server and the plugin exchange always comes from the server,
 * also if the plugin contains it by mistake.
 */
final class PluginClassLoader extends URLClassLoader {
    private static final List<String> SHARED = List.of("com.delaymesh.spi.", "org.slf4j.");
    private static final String SERVICES = "META-INF/services/";

    static {
        registerAsParallelCapable();
    }

    private final ClassLoader server;

    PluginClassLoader(String name, List<URL> jars, ClassLoader server) {
        super("plugin " + name, jars.toArray(URL[]::new), server);
        this.server = server;
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        synchronized (getClassLoadingLock(name)) {
            Class<?> loaded = findLoadedClass(name);
            if (loaded == null) {
                loaded =
                        SHARED.stream().anyMatch(name::startsWith)
                                ? server.loadClass(name)
                                : loadOwnFirst(name);
            }
            if (resolve) {
                resolveClass(loaded);
            }
            return loaded;
        }
    }

    private Class<?> loadOwnFirst(String name) throws ClassNotFoundException {
        try {
            return getPlatformClassLoader().loadClass(name);
        } catch (ClassNotFoundException notInJdk) {
            try {
                return findClass(name);
            } catch (ClassNotFoundException notInPlugin) {
                return server.loadClass(name);
            }
        }
    }

    @Override
    public URL getResource(String name) {
        URL own = findResource(name);
        return own != null || name.startsWith(SERVICES) ? own : server.getResource(name);
    }

    /**
     * Services are only found in the plugin itself. Those of the server would be its sinks, and
     * implementations for its versions of the libraries.
     */
    @Override
    public Enumeration<URL> getResources(String name) throws IOException {
        List<URL> found = new ArrayList<>(Collections.list(findResources(name)));
        if (!name.startsWith(SERVICES)) {
            found.addAll(Collections.list(server.getResources(name)));
        }
        return Collections.enumeration(found);
    }
}
