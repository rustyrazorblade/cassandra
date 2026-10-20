/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.flight;

/** The name patterns of the Flight SQL catalog calls: % matches any run, _ one character, and \ escapes. */
public final class SqlPattern
{
    private SqlPattern()
    {
    }

    /** Whether the name matches; a null pattern matches every name. */
    public static boolean matches(String pattern, String name)
    {
        return pattern == null || matches(pattern, 0, name, 0);
    }

    private static boolean matches(String p, int pi, String s, int si)
    {
        while (pi < p.length())
        {
            char c = p.charAt(pi);
            if (c == '%')
            {
                for (int i = si; i <= s.length(); i++)
                    if (matches(p, pi + 1, s, i))
                        return true;
                return false;
            }
            if (si >= s.length())
                return false;
            if (c == '\\' && pi + 1 < p.length())
            {
                if (p.charAt(pi + 1) != s.charAt(si))
                    return false;
                pi += 2;
                si++;
                continue;
            }
            if (c != '_' && c != s.charAt(si))
                return false;
            pi++;
            si++;
        }
        return si == s.length();
    }
}
