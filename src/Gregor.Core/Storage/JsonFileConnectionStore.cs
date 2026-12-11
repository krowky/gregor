using System.Text.Json;
using System.Text.Json.Serialization;

namespace Gregor.Core.Storage;

/// <summary>
/// MVP store: connections.json in the user's app-data folder.
/// TODO: move SaslPassword into the OS keychain (DPAPI / macOS Keychain / libsecret) for desktop,
/// and into a server-side secret store per user for the web host.
/// </summary>
public sealed class JsonFileConnectionStore : IClusterConnectionStore
{
    private static readonly JsonSerializerOptions Options = new()
    {
        WriteIndented = true,
        Converters = { new JsonStringEnumConverter() },
    };

    private readonly string _path;
    private readonly SemaphoreSlim _lock = new(1, 1);

    public JsonFileConnectionStore(string? path = null)
    {
        _path = path ?? Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "Gregor", "connections.json");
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
        try { await WriteAsync((await ReadAsync(ct)).Where(c => c.Id != id).ToList(), ct); }
        finally { _lock.Release(); }
    }

    private async Task<List<ClusterConnection>> ReadAsync(CancellationToken ct)
    {
        if (!File.Exists(_path)) return [];
        await using var stream = File.OpenRead(_path);
        return await JsonSerializer.DeserializeAsync<List<ClusterConnection>>(stream, Options, ct) ?? [];
    }

    private async Task WriteAsync(List<ClusterConnection> all, CancellationToken ct)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(_path)!);
        var tmp = _path + ".tmp";
        await using (var stream = File.Create(tmp))
            await JsonSerializer.SerializeAsync(stream, all, Options, ct);
        File.Move(tmp, _path, overwrite: true);
    }
}
