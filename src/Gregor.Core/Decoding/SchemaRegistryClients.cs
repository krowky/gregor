using System.Collections.Concurrent;
using Confluent.SchemaRegistry;

namespace Gregor.Core.Decoding;

/// <summary>The Schema Registry client for a cluster, or null when the connection has no registry configured.</summary>
public interface ISchemaRegistryClients
{
    ISchemaRegistryClient? For(ClusterConnection connection);
}

/// <summary>One client per registry URL + credentials, shared across browse sessions (clients cache schemas).</summary>
public sealed class SchemaRegistryClients : ISchemaRegistryClients, IDisposable
{
    private readonly ConcurrentDictionary<(string Url, string? User), CachedSchemaRegistryClient> _clients = new();

    public ISchemaRegistryClient? For(ClusterConnection connection)
    {
        if (string.IsNullOrWhiteSpace(connection.SchemaRegistryUrl)) return null;

        return _clients.GetOrAdd((connection.SchemaRegistryUrl!, connection.SchemaRegistryUsername), key =>
        {
            var config = new SchemaRegistryConfig { Url = key.Url, RequestTimeoutMs = 5000 };
            if (!string.IsNullOrEmpty(key.User))
            {
                config.BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo;
                config.BasicAuthUserInfo = $"{key.User}:{connection.SchemaRegistryPassword}";
            }
            return new CachedSchemaRegistryClient(config);
        });
    }

    public void Dispose()
    {
        foreach (var c in _clients.Values) c.Dispose();
    }
}
