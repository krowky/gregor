using Confluent.Kafka;

namespace Gregor.Core.Kafka;

/// <summary>
/// Where Core gets its Kafka clients. Everything that talks to a broker goes through this, so the code around the
/// clients (browsing, resets, producing) can run against any implementation of the Confluent client interfaces.
/// </summary>
public interface IKafkaClientFactory
{
    Task<ClusterConnection> GetConnectionAsync(Guid clusterId, CancellationToken ct);
    IAdminClient CreateAdmin(ClusterConnection c);

    /// <summary>
    /// A browsing consumer: manual Assign(), auto-commit off, offset store off, partition EOF events on, and a
    /// throwaway group id, so it never moves anyone's committed offsets.
    /// </summary>
    IConsumer<byte[], byte[]> CreateBrowsingConsumer(ClusterConnection c);
    IProducer<byte[], byte[]> CreateProducer(ClusterConnection c);
}

/// <summary>Builds Confluent client configs from a saved connection. Single place to handle SSL/SASL options.</summary>
public sealed class KafkaClientFactory(IClusterConnectionStore store) : IKafkaClientFactory
{
    public async Task<ClusterConnection> GetConnectionAsync(Guid clusterId, CancellationToken ct)
        => await store.GetAsync(clusterId, ct) ?? throw new KeyNotFoundException($"Cluster connection {clusterId} not found.");

    public IAdminClient CreateAdmin(ClusterConnection c)
        => new AdminClientBuilder(Apply(new AdminClientConfig(), c)).Build();

    /// <summary>
    /// A browsing consumer: manual Assign(), auto-commit off, offset store off and a throwaway group id,
    /// so it never moves anyone's committed offsets (a group is only created on the broker on join/commit).
    /// </summary>
    public IConsumer<byte[], byte[]> CreateBrowsingConsumer(ClusterConnection c)
    {
        var config = Apply(new ConsumerConfig
        {
            GroupId = $"gregor-browser-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            EnablePartitionEof = true,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            IsolationLevel = IsolationLevel.ReadCommitted,
        }, c);

        return new ConsumerBuilder<byte[], byte[]>(config)
            .SetErrorHandler((_, _) => { /* surfaced via Consume exceptions; hook logging here */ })
            .Build();
    }

    public IProducer<byte[], byte[]> CreateProducer(ClusterConnection c)
        => new ProducerBuilder<byte[], byte[]>(Apply(new ProducerConfig { Acks = Acks.All, EnableIdempotence = true }, c)).Build();

    private static T Apply<T>(T config, ClusterConnection c) where T : ClientConfig
    {
        config.BootstrapServers = c.BootstrapServers;
        config.ClientId = "gregor";
        config.SecurityProtocol = c.SecurityProtocol switch
        {
            SecurityProtocolKind.Ssl => SecurityProtocol.Ssl,
            SecurityProtocolKind.SaslPlaintext => SecurityProtocol.SaslPlaintext,
            SecurityProtocolKind.SaslSsl => SecurityProtocol.SaslSsl,
            _ => SecurityProtocol.Plaintext,
        };

        if (c.SaslMechanism is { } mech)
        {
            config.SaslMechanism = mech switch
            {
                SaslMechanismKind.ScramSha256 => SaslMechanism.ScramSha256,
                SaslMechanismKind.ScramSha512 => SaslMechanism.ScramSha512,
                _ => SaslMechanism.Plain,
            };
            config.SaslUsername = c.SaslUsername;
            config.SaslPassword = c.SaslPassword;
        }

        return config;
    }
}
