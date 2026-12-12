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

/// <summary>
/// A secret kept in the connections file as itself (no keychain, or the keychain failed). Marked, so a password that
/// happens to start like a keychain reference ("keychain:…") is never taken for one.
/// </summary>
internal static class PlainSecret
{
    private const string Prefix = "plain:";

    public static string Wrap(string plaintext) => Prefix + plaintext;

    public static bool TryUnwrap(string stored, out string plaintext)
    {
        var marked = stored.StartsWith(Prefix, StringComparison.Ordinal);
        plaintext = marked ? stored[Prefix.Length..] : "";
        return marked;
    }
}

/// <summary>A stored value no protector wrote (edited by hand): it reads as a password that couldn't be read.</summary>
internal static class UnknownSecret
{
    public static FormatException Error() => new("The saved password isn't in a format Gregor writes; enter it again.");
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
        if (!stored.StartsWith(Prefix, StringComparison.Ordinal)) throw UnknownSecret.Error();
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
            ? WithoutFinalNewline(SecretProcess.Run("security", ["find-generic-password", "-s", Service, "-a", stored[Prefix.Length..], "-w"]))
            : throw UnknownSecret.Error();

    // `security -w` ends its output with one newline; a password's own trailing newlines are part of it.
    private static string WithoutFinalNewline(string s) => s.EndsWith('\n') ? s[..^1] : s;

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
            : throw UnknownSecret.Error();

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
        catch { return PlainSecret.Wrap(plaintext); }
    }

    public string Unprotect(string key, string stored)
        => PlainSecret.TryUnwrap(stored, out var plain) ? plain : inner.Unprotect(key, stored);

    // The connection is already gone from the file: a keychain that can't be reached now leaves an unused entry behind,
    // which is better than reporting a delete that did happen as failed.
    public void Remove(string key)
    {
        try { inner.Remove(key); }
        catch { }
    }
}

/// <summary>No keychain: values stay in the connections file, which is readable by the owner only (chmod 600).</summary>
internal sealed class FilePermissionSecretProtector : ISecretProtector
{
    public string Protect(string key, string plaintext) => PlainSecret.Wrap(plaintext);
    public string Unprotect(string key, string stored) => PlainSecret.TryUnwrap(stored, out var plain) ? plain : throw UnknownSecret.Error();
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
        // Both outputs are read at the same time (one filling up while the other is read would block both processes),
        // and in the background, so the timeout below also covers a tool that hangs without closing them (a keyring
        // waiting to be unlocked, say). The callers hold the connection store's lock.
        var output = p.StandardOutput.ReadToEndAsync();
        var error = p.StandardError.ReadToEndAsync();
        if (stdin is not null)
        {
            p.StandardInput.Write(stdin);
            p.StandardInput.Close();
        }
        var timeout = TimeSpan.FromSeconds(10);
        if (!p.WaitForExit(timeout) || !Task.WaitAll([output, error], timeout))
        {
            try { p.Kill(entireProcessTree: true); } catch (InvalidOperationException) { /* already exited */ }
            throw new TimeoutException($"{file} didn't answer within {timeout.TotalSeconds:0} s");
        }
        if (p.ExitCode != 0) throw new InvalidOperationException($"{file} failed ({p.ExitCode}): {error.Result.Trim()}");
        return output.Result;
    }
}
