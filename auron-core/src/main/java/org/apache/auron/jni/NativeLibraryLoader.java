/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.auron.jni;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;

/**
 * Loads the Auron native library from the classpath, selecting the correct
 * platform-specific binary based on the running JVM's OS and architecture.
 *
 * <p>The native libraries are packaged inside the {@code auron-core} jar under
 * {@code native/<os>-<arch>/} directories, for example:
 * <ul>
 *   <li>{@code native/linux-x86_64/libauron.so}</li>
 *   <li>{@code native/linux-aarch64/libauron.so}</li>
 *   <li>{@code native/macos-x86_64/libauron.dylib}</li>
 *   <li>{@code native/macos-aarch64/libauron.dylib}</li>
 *   <li>{@code native/windows-x86_64/auron.dll}</li>
 * </ul>
 *
 * <p>At runtime the loader resolves the directory from {@code os.name} and
 * {@code os.arch} system properties, extracts the binary to a temporary file,
 * and loads it via {@link System#load(String)}. This allows a single jar to
 * carry native binaries for multiple architectures simultaneously.
 */
public final class NativeLibraryLoader {

    private static volatile boolean loaded = false;

    private NativeLibraryLoader() {}

    /**
     * Loads the native library exactly once. Subsequent calls are no-ops.
     *
     * @throws IllegalStateException if the library cannot be found or loaded.
     */
    public static synchronized void load() {
        if (loaded) {
            return;
        }
        String libName = System.mapLibraryName("auron");
        String resourcePath = resolveResourcePath(libName);

        ClassLoader classLoader = NativeLibraryLoader.class.getClassLoader();
        try (InputStream in = classLoader.getResourceAsStream(resourcePath)) {
            if (in == null) {
                throw new IllegalStateException("Native library not found on classpath: " + resourcePath
                        + " (os.name=" + System.getProperty("os.name")
                        + ", os.arch=" + System.getProperty("os.arch") + ")");
            }
            File tempFile = File.createTempFile("libauron-", ".tmp");
            tempFile.deleteOnExit();
            Files.copy(in, tempFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
            System.load(tempFile.getAbsolutePath());
        } catch (IOException e) {
            throw new IllegalStateException("Error loading native library: " + resourcePath, e);
        }
        loaded = true;
    }

    /**
     * Resolves the classpath resource path for the native library based on the
     * current OS and architecture.
     *
     * @param libName the platform-mapped library file name, e.g. {@code libauron.so}
     * @return the classpath resource path, e.g. {@code native/linux-x86_64/libauron.so}
     */
    static String resolveResourcePath(String libName) {
        return "native/" + resolvePlatformTag() + "/" + libName;
    }

    /**
     * Resolves a {@code <os>-<arch>} platform tag from JVM system properties.
     */
    static String resolvePlatformTag() {
        String os = normalizeOs(System.getProperty("os.name"));
        String arch = normalizeArch(System.getProperty("os.arch"));
        return os + "-" + arch;
    }

    private static String normalizeOs(String osName) {
        if (osName == null) {
            return "unknown";
        }
        String os = osName.toLowerCase();
        if (os.contains("linux")) {
            return "linux";
        }
        if (os.contains("mac") || os.contains("darwin")) {
            return "macos";
        }
        if (os.contains("windows")) {
            return "windows";
        }
        if (os.contains("aix")) {
            return "aix";
        }
        return "unknown";
    }

    private static String normalizeArch(String osArch) {
        if (osArch == null) {
            return "unknown";
        }
        String arch = osArch.toLowerCase();
        if (arch.equals("x86_64") || arch.equals("amd64")) {
            return "x86_64";
        }
        if (arch.equals("aarch64") || arch.equals("arm64")) {
            return "aarch64";
        }
        if (arch.equals("i386")
                || arch.equals("i486")
                || arch.equals("i586")
                || arch.equals("i686")
                || arch.equals("x86")) {
            return "x86";
        }
        if (arch.equals("ppc64") || arch.equals("power64") || arch.equals("powerpc64")) {
            return "ppc64";
        }
        if (arch.equals("ppc64le") || arch.equals("power64le")) {
            return "ppc64le";
        }
        if (arch.equals("s390") || arch.equals("s390x")) {
            return "s390x";
        }
        return arch;
    }
}
