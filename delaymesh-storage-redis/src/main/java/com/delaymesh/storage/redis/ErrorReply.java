// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * An error that Redis has replied.
 *
 * @param code the code of the error, such as {@code OOM}. The rest of the text is not kept, because
 *     Redis may repeat the arguments of a command there
 * @param executed whether the command may have changed something
 */
record ErrorReply(String code, boolean executed) {
    private static final String REJECTIONS =
            "(OOM|READONLY|LOADING|MASTERDOWN|CLUSTERDOWN|TRYAGAIN|BUSY|MISCONF|NOREPLICAS|NOAUTH"
                    + "|WRONGPASS|NOPERM)\\b";

    /**
     * Before Redis 7, the error of a command in a script follows the name and the line of the
     * script, sometimes repeated: {@code ERR Error running script (call to f_…): @user_script:9:
     * -READONLY You can't write …}.
     */
    private static final Pattern NOT_EXECUTED =
            Pattern.compile(
                    "(?:ERR Error running script [^@]*(?:@user_script: ?[0-9]+: )+-?)?"
                            + REJECTIONS);

    private static final Pattern CODE = Pattern.compile("[A-Z][A-Z0-9_]*\\b");

    static ErrorReply parse(String message) {
        Matcher rejection = NOT_EXECUTED.matcher(message);
        if (rejection.lookingAt()) {
            return new ErrorReply(rejection.group(1), false);
        }
        Matcher code = CODE.matcher(message);
        return new ErrorReply(code.lookingAt() ? code.group() : "an error", true);
    }
}
