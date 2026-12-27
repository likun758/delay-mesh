// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import java.lang.reflect.Constructor;
import java.lang.reflect.Executable;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** Describes the public and protected members of a type, one per line. */
final class PublicApi {

    private static final List<String> OBJECT_METHODS = List.of("equals", "hashCode", "toString");

    private PublicApi() {}

    static List<String> describe(Class<?> type) {
        TreeSet<String> lines = new TreeSet<>();
        String owner = type.getName();
        lines.add(owner + " is " + header(type));
        if (type.isRecord()) {
            lines.add(
                    owner
                            + " has components "
                            + Arrays.stream(type.getRecordComponents())
                                    .map(c -> c.getGenericType().getTypeName() + " " + c.getName())
                                    .collect(Collectors.joining(", ", "(", ")")));
        }
        for (Field field : type.getDeclaredFields()) {
            if (isVisible(field.getModifiers()) && !field.isSynthetic()) {
                lines.add(field.toGenericString());
            }
        }
        for (Constructor<?> constructor : type.getDeclaredConstructors()) {
            if (isVisible(constructor)) {
                lines.add(constructor.toGenericString());
            }
        }
        for (Method method : type.getDeclaredMethods()) {
            if (isVisible(method) && !OBJECT_METHODS.contains(method.getName())) {
                // An implementation may synchronize a method. That does not concern its callers.
                lines.add(method.toGenericString().replaceFirst("\\bsynchronized ", ""));
            }
        }
        return List.copyOf(lines);
    }

    private static String header(Class<?> type) {
        StringBuilder header = new StringBuilder(type.toGenericString());
        if (type.getSuperclass() != null) {
            header.append(" extends ").append(type.getGenericSuperclass().getTypeName());
        }
        if (type.getInterfaces().length > 0) {
            header.append(
                    Arrays.stream(type.getGenericInterfaces())
                            .map(java.lang.reflect.Type::getTypeName)
                            .collect(Collectors.joining(", ", " implements ", "")));
        }
        return header.toString();
    }

    private static boolean isVisible(Executable member) {
        return isVisible(member.getModifiers()) && !member.isSynthetic();
    }

    private static boolean isVisible(int modifiers) {
        return Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers);
    }
}
