using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace Gregor.Core.Storage;

/// <summary>
/// Desktop store: connections.json in the user's app-data folder. Passwords go through <see cref="ISecretProtector"/>
/// (DPAPI on Windows, the OS keychain on macOS/Linux when there is one); the file is owner-only (chmod 600) on
/// macOS/Linux. The web host should register its own per-user store instead.
/// </summary>
/// <remarks>
/// Saving or deleting one connection leaves the others exactly as stored: their secrets are never read back and written
/// again, so a keychain that is locked at that moment can't erase them. A file that can't be read (hand-edited, damaged)
/// is moved aside, never overwritten, and the store starts empty.
/// </remarks>
public sealed class JsonFileConnectionStore(ISecretProtector secrets, TimeProvider time, string path) : IClusterConnectionStore
{
    private static readonly JsonSerializerOptions Options = new()
    {
        WriteIndented = true,
        Converters = { new JsonStringEnumConverter() },
    };

    private readonly SemaphoreSlim _lock = new(1, 1);

    public async Task<IReadOnlyList<ClusterConnection>> GetAllAsync(CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try { return (await ReadStoredAsync(ct)).Select(Reveal).ToList(); }
        finally { _lock.Release(); }
    }

    public async Task<ClusterConnection?> GetAsync(Guid id, CancellationToken ct = default)
        => (await GetAllAsync(ct)).FirstOrDefault(c => c.Id == id);

    public async Task SaveAsync(ClusterConnection connection, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var all = await ReadStoredAsync(ct);
            var index = all.FindIndex(c => c.Id == connection.Id);
            var previous = index >= 0 ? all[index] : null;
            // A password that couldn't be read when the connection was loaded, and wasn't typed again, stays as saved.
            var keepSasl = connection is { SaslPassword: null, SaslPasswordUnreadable: true };
            var keepRegistry = connection is { SchemaRegistryPassword: null, SchemaRegistryPasswordUnreadable: true };
            var stored = connection with
            {
                SaslPassword = keepSasl ? previous?.SaslPassword
                    : connection.SaslPassword is null ? null : secrets.Protect(SaslKey(connection), connection.SaslPassword),
                SchemaRegistryPassword = keepRegistry ? previous?.SchemaRegistryPassword
                    : connection.SchemaRegistryPassword is null ? null : secrets.Protect(RegistryKey(connection), connection.SchemaRegistryPassword),
                SaslPasswordUnreadable = false,
                SchemaRegistryPasswordUnreadable = false,
            };
            // An edited connection keeps its place in the list.
            var updated = index >= 0
                ? all.Select((c, i) => i == index ? stored : c).Where((c, i) => c.Id != connection.Id || i == index).ToList()
                : [.. all, stored];
            await WriteAsync(updated, ct);

            // A password that was cleared shouldn't linger in the keychain.
            if (previous?.SaslPassword is not null && stored.SaslPassword is null) secrets.Remove(SaslKey(connection));
            if (previous?.SchemaRegistryPassword is not null && stored.SchemaRegistryPassword is null) secrets.Remove(RegistryKey(connection));
        }
        finally { _lock.Release(); }
    }

    public async Task DeleteAsync(Guid id, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var all = await ReadStoredAsync(ct);
            await WriteAsync(all.Where(c => c.Id != id).ToList(), ct);
            // Only once the connection is gone from the file, so a failed write doesn't leave it without its secrets.
            foreach (var c in all.Where(c => c.Id == id))
            {
                if (c.SaslPassword is not null) secrets.Remove(SaslKey(c));
                if (c.SchemaRegistryPassword is not null) secrets.Remove(RegistryKey(c));
            }
        }
        finally { _lock.Release(); }
    }

    private static string SaslKey(ClusterConnection c) => $"{c.Id}/sasl";
    private static string RegistryKey(ClusterConnection c) => $"{c.Id}/schema-registry";

    private ClusterConnection Reveal(ClusterConnection c)
    {
        var sasl = c.SaslPassword is null ? null : TryUnprotect(SaslKey(c), c.SaslPassword);
        var registry = c.SchemaRegistryPassword is null ? null : TryUnprotect(RegistryKey(c), c.SchemaRegistryPassword);
        return c with
        {
            SaslPassword = sasl,
            SchemaRegistryPassword = registry,
            SaslPasswordUnreadable = c.SaslPassword is not null && sasl is null,
            SchemaRegistryPasswordUnreadable = c.SchemaRegistryPassword is not null && registry is null,
        };
    }

    // A secret that can't be read back (keychain locked, file moved to another OS) shouldn't make the whole list unreadable.
    private string? TryUnprotect(string key, string stored)
    {
        try { return secrets.Unprotect(key, stored); }
        catch { return null; }
    }

    /// <summary>The connections as stored: passwords are what <see cref="ISecretProtector.Protect"/> returned.</summary>
    private async Task<List<ClusterConnection>> ReadStoredAsync(CancellationToken ct)
    {
        if (!File.Exists(path)) return [];
        var bytes = await File.ReadAllBytesAsync(path, ct);
        List<ClusterConnection?>? stored;
        bool missingIds;
        try
        {
            // Ids are generated when missing (a hand-written entry): note it, so the generated ids are kept.
            missingIds = JsonNode.Parse(bytes) is JsonArray array && array.Any(e => e is JsonObject o && !o.ContainsKey(nameof(ClusterConnection.Id)));
            stored = JsonSerializer.Deserialize<List<ClusterConnection?>>(bytes, Options);
        }
        catch (JsonException) { stored = null; missingIds = false; }

        if (stored is null || stored.Any(c => c is null))
        {
            MoveAside();
            return [];
        }
        var all = stored.Select(c => c!).ToList();
        if (missingIds) await WriteAsync(all, ct);
        return all;
    }

    /// <summary>Keeps an unreadable file for the user to fix or recover, as connections.json.unreadable-&lt;time&gt;.</summary>
    private void MoveAside()
    {
        var target = $"{path}.unreadable-{time.GetUtcNow():yyyyMMdd-HHmmss}";
        for (var n = 2; File.Exists(target); n++) target = $"{path}.unreadable-{time.GetUtcNow():yyyyMMdd-HHmmss}-{n}";
        File.Move(path, target);
    }

    private async Task WriteAsync(List<ClusterConnection> all, CancellationToken ct)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        var tmp = path + ".tmp";
        File.Delete(tmp);
        // Owner-only from the moment it exists: it may hold passwords.
        var options = new FileStreamOptions { Mode = FileMode.CreateNew, Access = FileAccess.Write };
        if (!OperatingSystem.IsWindows()) options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        await using (var stream = new FileStream(tmp, options))
            await JsonSerializer.SerializeAsync(stream, all, Options, ct);
        File.Move(tmp, path, overwrite: true);
    }
}
