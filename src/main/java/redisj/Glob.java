package redisj;

/** Redis-style glob matcher: * ? [abc] [a-z] [^x] and backslash escape. Iterative, no regex (no ReDoS). */
public final class Glob {
    public static boolean match(String p, String s) {
        int pi = 0, si = 0, starP = -1, starS = -1;
        while (si < s.length()) {
            if (pi < p.length()) {
                char c = p.charAt(pi);
                if (c == '*') { starP = pi++; starS = si; continue; }
                if (c == '?') { pi++; si++; continue; }
                if (c == '[') {
                    int end = p.indexOf(']', pi + 1);
                    if (end > 0) {
                        if (classMatch(p, pi + 1, end, s.charAt(si))) { pi = end + 1; si++; continue; }
                        if (starP >= 0) { pi = starP + 1; si = ++starS; continue; }
                        return false;
                    }
                }
                if (c == '\\' && pi + 1 < p.length()) c = p.charAt(++pi);
                if (c == s.charAt(si)) { pi++; si++; continue; }
            }
            if (starP >= 0) { pi = starP + 1; si = ++starS; continue; }
            return false;
        }
        while (pi < p.length() && p.charAt(pi) == '*') pi++;
        return pi == p.length();
    }

    private static boolean classMatch(String p, int from, int to, char ch) {
        boolean neg = from < to && p.charAt(from) == '^';
        if (neg) from++;
        boolean m = false;
        for (int i = from; i < to; i++) {
            char c = p.charAt(i);
            if (c == '\\' && i + 1 < to) { c = p.charAt(++i); if (c == ch) m = true; }
            else if (i + 2 < to && p.charAt(i + 1) == '-') {
                char hi = p.charAt(i + 2); char lo = c;
                if (lo > hi) { char t = lo; lo = hi; hi = t; }
                if (ch >= lo && ch <= hi) m = true;
                i += 2;
            } else if (c == ch) m = true;
        }
        return m != neg;
    }
}
