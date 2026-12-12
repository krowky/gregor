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
    // The password is part of the key: a changed password must not keep using a client signed in with the old one, and
    // two connections with the same URL and user but different passwords must not share one. Lazy, so that two threads
    // asking at once don't both create a client (the loser would never be disposed).
    private readonly ConcurrentDictionary<(string Url, string? User, string? Password), Lazy<CachedSchemaRegistryClient>> _clients = new();

    public ISchemaRegistryClient? For(ClusterConnection connection)
    {
        if (string.IsNullOrWhiteSpace(connection.SchemaRegistryUrl)) return null;

        var user = string.IsNullOrEmpty(connection.SchemaRegistryUsername) ? null : connection.SchemaRegistryUsername;
        return _clients.GetOrAdd((connection.SchemaRegistryUrl!, user, user is null ? null : connection.SchemaRegistryPassword),
            key => new Lazy<CachedSchemaRegistryClient>(() =>
            {
                var config = new SchemaRegistryConfig { Url = key.Url, RequestTimeoutMs = 5000 };
                if (key.User is not null)
                {
                    config.BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo;
                    config.BasicAuthUserInfo = $"{key.User}:{key.Password}";
                }
                return new CachedSchemaRegistryClient(config);
            })).Value;
    }

    public void Dispose()
    {
        foreach (var c in _clients.Values.Where(c => c.IsValueCreated)) c.Value.Dispose();
    }
}
