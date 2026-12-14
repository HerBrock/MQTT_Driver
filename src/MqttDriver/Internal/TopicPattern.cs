namespace MqttDriver.Internal;

/// <summary>Matching of MQTT topic filters and of the simple <c>*</c>/<c>?</c> patterns of discovery.</summary>
internal static class TopicPattern
{
    /// <summary>
    /// True if <paramref name="topic"/> (exact, no wildcards) matches the MQTT <paramref name="filter"/>,
    /// with the broker's rules: <c>+</c> is one whole level, <c>#</c> at the end is any number of levels
    /// (zero included, so <c>a/#</c> matches <c>a</c>).
    /// </summary>
    public static bool FilterMatches(string filter, string topic)
    {
        var f = filter.Split('/');
        var t = topic.Split('/');
        for (var i = 0; i < f.Length; i++)
        {
            if (f[i] == "#")
                return true;
            if (i >= t.Length)
                return false;
            if (f[i] != "+" && !string.Equals(f[i], t[i], StringComparison.Ordinal))
                return false;
        }
        return f.Length == t.Length;
    }

    /// <summary>
    /// True if every topic <paramref name="filter"/> matches is also matched by <paramref name="cover"/>.
    /// A <c>+</c> in <paramref name="filter"/> is only covered by a <c>+</c> or <c>#</c> in <paramref name="cover"/>.
    /// </summary>
    public static bool FilterCovers(string cover, string filter) => FilterMatches(cover, filter);

    /// <summary>True if <paramref name="text"/> matches <paramref name="pattern"/>: <c>*</c> any text, <c>?</c> one character, case-sensitive.</summary>
    public static bool GlobMatches(string pattern, string text)
    {
        // Classic two-pointer matching with backtracking to the last '*': linear in practice, no regex.
        int p = 0, t = 0, star = -1, mark = 0;
        while (t < text.Length)
        {
            if (p < pattern.Length && (pattern[p] == '?' || pattern[p] == text[t]))
            {
                p++;
                t++;
            }
            else if (p < pattern.Length && pattern[p] == '*')
            {
                star = p++;
                mark = t;
            }
            else if (star >= 0)
            {
                p = star + 1;
                t = ++mark;
            }
            else
            {
                return false;
            }
        }
        while (p < pattern.Length && pattern[p] == '*')
            p++;
        return p == pattern.Length;
    }
}
