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
package org.apache.gluten.vectorized;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** Matches only rows whose pattern could not be compiled by RE2. */
public final class OmniRLikeMatcher {
    private OmniRLikeMatcher() {}

    public static native boolean initialize();

    static byte[] matchBatch(byte[] data, int[] ends) {
        byte[] results = new byte[ends.length / 2];
        int start = 0;
        String last = null;
        Pattern compiled = null;
        for (int i = 0; i < results.length; i++) {
            int middle = ends[2 * i];
            int end = ends[2 * i + 1];
            String regex = new String(data, middle, end - middle, StandardCharsets.UTF_8);
            if (!regex.equals(last)) {
                try {
                    compiled = Pattern.compile(regex);
                } catch (PatternSyntaxException e) {
                    // Native reports the original row and discards the entire output vector.
                    results[i] = -1;
                    return results;
                }
                last = regex;
            }
            String text = new String(data, start, middle - start, StandardCharsets.UTF_8);
            results[i] = (byte) (compiled.matcher(text).find(0) ? 1 : 0);
            start = end;
        }
        return results;
    }
}
