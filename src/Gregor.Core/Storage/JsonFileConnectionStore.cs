using System.Text.Json;
using System.Text.Json.Serialization;

namespace Gregor.Core.Storage;

/// <summary>
/// Desktop store: connections.json in the user's app-data folder. Passwords go through <see cref="ISecretProtector"/>
/// (DPAPI on Windows); the file is owner-only (chmod 600) on macOS/Linux.
/// The web host should register its own per-user store instead.
/// </summary>
public sealed class JsonFileConnectionStore : IClusterConnectionStore
{
    private static readonly JsonSerializerOptions Options = new()
    {
        WriteIndented = true,
        Converters = { new JsonStringEnumConverter() },
    };

    private readonly string _path;
    private readonly ISecretProtector _secrets;
    private readonly SemaphoreSlim _lock = new(1, 1);

    public JsonFileConnectionStore(string? path = null) : this(new FilePermissionSecretProtector(), path) { }

    public JsonFileConnectionStore(ISecretProtector secrets, string? path = null)
    {
        _secrets = secrets;
        _path = path ?? Path.Combine(GregorPaths.ConfigDir, "connections.json");
    }

    public async Task<IReadOnlyList<ClusterConnection>> GetAllAsync(CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try { return await ReadAsync(ct); }
        finally { _lock.Release(); }
    }

    public async Task<ClusterConnection?> GetAsync(Guid id, CancellationToken ct = default)
        => (await GetAllAsync(ct)).FirstOrDefault(c => c.Id == id);

    public async Task SaveAsync(ClusterConnection connection, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var all = (await ReadAsync(ct)).Where(c => c.Id != connection.Id).Append(connection).ToList();
            await WriteAsync(all, ct);
        }
        finally { _lock.Release(); }
    }

    public async Task DeleteAsync(Guid id, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var all = await ReadAsync(ct);
            foreach (var c in all.Where(c => c.Id == id))
            {
                _secrets.Remove(SaslKey(c));
                _secrets.Remove(RegistryKey(c));
            }
            await WriteAsync(all.Where(c => c.Id != id).ToList(), ct);
        }
        finally { _lock.Release(); }
    }

    private static string SaslKey(ClusterConnection c) => $"{c.Id}/sasl";
    private static string RegistryKey(ClusterConnection c) => $"{c.Id}/schema-registry";

    // A secret that can't be read back (keychain locked, file moved to another OS) shouldn't make the whole list unreadable.
    private string? TryUnprotect(string key, string stored)
    {
        try { return _secrets.Unprotect(key, stored); }
        catch { return null; }
    }

    private async Task<List<ClusterConnection>> ReadAsync(CancellationToken ct)
    {
        if (!File.Exists(_path)) return [];
        await using var stream = File.OpenRead(_path);
        var stored = await JsonSerializer.DeserializeAsync<List<ClusterConnection>>(stream, Options, ct) ?? [];
        return stored.Select(c => c with
        {
            SaslPassword = c.SaslPassword is null ? null : TryUnprotect(SaslKey(c), c.SaslPassword),
            SchemaRegistryPassword = c.SchemaRegistryPassword is null ? null : TryUnprotect(RegistryKey(c), c.SchemaRegistryPassword),
        }).ToList();
    }

    private async Task WriteAsync(List<ClusterConnection> all, CancellationToken ct)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(_path)!);
        var protectedAll = all.Select(c => c with
        {
            SaslPassword = c.SaslPassword is null ? null : _secrets.Protect(SaslKey(c), c.SaslPassword),
            SchemaRegistryPassword = c.SchemaRegistryPassword is null ? null : _secrets.Protect(RegistryKey(c), c.SchemaRegistryPassword),
        }).ToList();

        var tmp = _path + ".tmp";
        await using (var stream = File.Create(tmp))
            await JsonSerializer.SerializeAsync(stream, protectedAll, Options, ct);
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(tmp, UnixFileMode.UserRead | UnixFileMode.UserWrite);
        File.Move(tmp, _path, overwrite: true);
    }
}
