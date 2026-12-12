using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;

namespace Gregor.Core.Storage;

public static class SecretProtector
{
    /// <summary>
    /// Windows: DPAPI. macOS: Keychain. Linux: Secret Service (GNOME Keyring/KWallet via secret-tool) when available,
    /// else the owner-only (chmod 600) connections file.
    /// </summary>
    public static ISecretProtector ForCurrentPlatform()
    {
        if (OperatingSystem.IsWindows()) return new DpapiSecretProtector();
        if (OperatingSystem.IsMacOS()) return new FallbackSecretProtector(new MacKeychainSecretProtector());
        if (SecretToolSecretProtector.IsAvailable()) return new FallbackSecretProtector(new SecretToolSecretProtector());
        return new FilePermissionSecretProtector();
    }
}

/// <summary>Windows: DPAPI, bound to the current user account. Stored as "dpapi:&lt;base64&gt;".</summary>
internal sealed class DpapiSecretProtector : ISecretProtector
{
    private const string Prefix = "dpapi:";
    private static readonly byte[] Entropy = "Gregor.v1"u8.ToArray();

    public string Protect(string key, string plaintext)
    {
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException();
        return Prefix + Convert.ToBase64String(ProtectedData.Protect(Encoding.UTF8.GetBytes(plaintext), Entropy, DataProtectionScope.CurrentUser));
    }

    public string Unprotect(string key, string stored)
    {
        if (!stored.StartsWith(Prefix, StringComparison.Ordinal)) return stored; // legacy plain value
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException("This password was encrypted on Windows; enter it again.");
        return Encoding.UTF8.GetString(ProtectedData.Unprotect(Convert.FromBase64String(stored[Prefix.Length..]), Entropy, DataProtectionScope.CurrentUser));
    }

    public void Remove(string key) { }
}

/// <summary>macOS Keychain through the system `security` tool. Stored in the file as "keychain:&lt;key&gt;".</summary>
internal sealed class MacKeychainSecretProtector : ISecretProtector
{
    private const string Prefix = "keychain:";
    private const string Service = "Gregor";

    public string Protect(string key, string plaintext)
    {
        // -U updates an existing item. The secret is passed as an argument: `security` has no stdin mode for -w.
        SecretProcess.Run("security", ["add-generic-password", "-U", "-s", Service, "-a", key, "-w", plaintext]);
        return Prefix + key;
    }

    public string Unprotect(string key, string stored)
        => stored.StartsWith(Prefix, StringComparison.Ordinal)
            ? SecretProcess.Run("security", ["find-generic-password", "-s", Service, "-a", stored[Prefix.Length..], "-w"]).TrimEnd('\n')
            : stored;

    public void Remove(string key)
    {
        try { SecretProcess.Run("security", ["delete-generic-password", "-s", Service, "-a", key]); } catch { /* not there */ }
    }
}

/// <summary>Linux Secret Service through `secret-tool` (libsecret). The secret goes over stdin. Stored as "secret-service:&lt;key&gt;".</summary>
internal sealed class SecretToolSecretProtector : ISecretProtector
{
    private const string Prefix = "secret-service:";

    public static bool IsAvailable()
        => (Environment.GetEnvironmentVariable("PATH") ?? "")
            .Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries)
            .Any(dir => File.Exists(Path.Combine(dir, "secret-tool")));

    public string Protect(string key, string plaintext)
    {
        SecretProcess.Run("secret-tool", ["store", "--label", $"Gregor: {key}", "service", "gregor", "account", key], stdin: plaintext);
        return Prefix + key;
    }

    public string Unprotect(string key, string stored)
        => stored.StartsWith(Prefix, StringComparison.Ordinal)
            ? SecretProcess.Run("secret-tool", ["lookup", "service", "gregor", "account", stored[Prefix.Length..]])
            : stored;

    public void Remove(string key)
    {
        try { SecretProcess.Run("secret-tool", ["clear", "service", "gregor", "account", key]); } catch { /* not there */ }
    }
}

/// <summary>
/// Uses the OS keychain, but never loses a password because of it: if storing fails (no keyring running, locked,
/// headless session) the value stays in the owner-only file instead.
/// </summary>
internal sealed class FallbackSecretProtector(ISecretProtector inner) : ISecretProtector
{
    public string Protect(string key, string plaintext)
    {
        try { return inner.Protect(key, plaintext); }
        catch { return plaintext; }
    }

    public string Unprotect(string key, string stored) => inner.Unprotect(key, stored);
    public void Remove(string key) => inner.Remove(key);
}

/// <summary>No keychain: values stay as-is; the connections file is readable by the owner only (chmod 600).</summary>
internal sealed class FilePermissionSecretProtector : ISecretProtector
{
    public string Protect(string key, string plaintext) => plaintext;
    public string Unprotect(string key, string stored) => stored;
    public void Remove(string key) { }
}

internal static class SecretProcess
{
    public static string Run(string file, IEnumerable<string> args, string? stdin = null)
    {
        var psi = new ProcessStartInfo(file)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            RedirectStandardInput = stdin is not null,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        foreach (var a in args) psi.ArgumentList.Add(a);
        using var p = Process.Start(psi) ?? throw new InvalidOperationException($"Couldn't start {file}");
        if (stdin is not null)
        {
            p.StandardInput.Write(stdin);
            p.StandardInput.Close();
        }
        var output = p.StandardOutput.ReadToEnd();
        var error = p.StandardError.ReadToEnd();
        if (!p.WaitForExit(10_000)) { p.Kill(); throw new TimeoutException($"{file} timed out"); }
        if (p.ExitCode != 0) throw new InvalidOperationException($"{file} failed ({p.ExitCode}): {error.Trim()}");
        return output;
    }
}

/// <summary>Test helper: whether the Secret Service holds a Gregor secret for this key.</summary>
public static class SecretToolProbe
{
    public static bool Has(string key)
    {
        try { return SecretProcess.Run("secret-tool", ["lookup", "service", "gregor", "account", key]).Length > 0; }
        catch { return false; }
    }
}
