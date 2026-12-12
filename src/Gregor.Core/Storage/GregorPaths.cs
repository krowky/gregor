namespace Gregor.Core.Storage;

public static class GregorPaths
{
    /// <summary>Config folder: GREGOR_CONFIG_DIR if set (tests, screenshots, portable), else the user's app-data folder.</summary>
    public static string ConfigDir =>
        Environment.GetEnvironmentVariable("GREGOR_CONFIG_DIR") is { Length: > 0 } custom
            ? custom
            : Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "Gregor");

    /// <summary>Append-only record of every offset reset (with the previous offsets, so it can be undone by hand).</summary>
    public static string ResetAuditLog => Path.Combine(ConfigDir, "reset-audit.log");
}
