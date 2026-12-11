using System.Security.Cryptography;
using System.Text;

namespace Gregor.Core.Storage;

public static class SecretProtector
{
    public static ISecretProtector ForCurrentPlatform()
        => OperatingSystem.IsWindows() ? new DpapiSecretProtector() : new FilePermissionSecretProtector();
}

/// <summary>Windows: DPAPI, bound to the current user account. Stored as "dpapi:&lt;base64&gt;".</summary>
internal sealed class DpapiSecretProtector : ISecretProtector
{
    private const string Prefix = "dpapi:";
    private static readonly byte[] Entropy = "Gregor.v1"u8.ToArray();

    public string Protect(string plaintext)
    {
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException();
        return Prefix + Convert.ToBase64String(ProtectedData.Protect(Encoding.UTF8.GetBytes(plaintext), Entropy, DataProtectionScope.CurrentUser));
    }

    public string Unprotect(string stored)
    {
        if (!stored.StartsWith(Prefix, StringComparison.Ordinal)) return stored; // legacy plain value
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException();
        return Encoding.UTF8.GetString(ProtectedData.Unprotect(Convert.FromBase64String(stored[Prefix.Length..]), Entropy, DataProtectionScope.CurrentUser));
    }
}

/// <summary>
/// macOS/Linux v1: values stay as-is; protection comes from the store file being readable by the owner only (chmod 600).
/// TODO v2: macOS Keychain / libsecret.
/// </summary>
internal sealed class FilePermissionSecretProtector : ISecretProtector
{
    public string Protect(string plaintext) => plaintext;
    public string Unprotect(string stored) => stored;
}
