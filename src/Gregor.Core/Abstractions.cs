namespace Gregor.Core;

/// <summary>Where saved connections (incl. secrets) live. Desktop: local file/OS keychain. Web: server-side store per user.</summary>
public interface IClusterConnectionStore
{
    Task<IReadOnlyList<ClusterConnection>> GetAllAsync(CancellationToken ct = default);
    Task<ClusterConnection?> GetAsync(Guid id, CancellationToken ct = default);
    Task SaveAsync(ClusterConnection connection, CancellationToken ct = default);
    Task DeleteAsync(Guid id, CancellationToken ct = default);
}

/// <summary>Cluster metadata: topics, partitions, consumer groups, lag.</summary>
public interface IClusterService
{
    Task<IReadOnlyList<TopicInfo>> GetTopicsAsync(Guid clusterId, bool includeInternal = false, CancellationToken ct = default);
    Task<IReadOnlyList<PartitionInfo>> GetPartitionsAsync(Guid clusterId, string topic, CancellationToken ct = default);
    Task<IReadOnlyList<ConsumerGroupInfo>> GetConsumerGroupsAsync(Guid clusterId, CancellationToken ct = default);
    Task<IReadOnlyList<ConsumerGroupLag>> GetConsumerGroupLagAsync(Guid clusterId, string groupId, CancellationToken ct = default);
    /// <summary>State, member count and per-partition lag for one group.</summary>
    Task<ConsumerGroupDetails> GetConsumerGroupDetailsAsync(Guid clusterId, string groupId, CancellationToken ct = default);
    /// <summary>Computes new offsets without changing anything; includes a blocker when the group is active.</summary>
    Task<ResetPreview> PreviewResetAsync(ResetOffsetsRequest request, CancellationToken ct = default);
    /// <summary>
    /// Applies a reset after re-checking that the group has no active members and that the preview still matches
    /// the committed offsets (nobody committed in between). Writes an audit entry with the previous offsets.
    /// </summary>
    Task<ResetResult> ApplyResetAsync(ResetOffsetsRequest request, ResetPreview confirmedPreview, CancellationToken ct = default);

    /// <summary>Tests connectivity; returns broker count.</summary>
    Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default);
}

/// <summary>Reads messages without side effects (never commits offsets). Streams so both Avalonia and SignalR can consume it.</summary>
public interface IMessageBrowser
{
    IAsyncEnumerable<KafkaMessage> BrowseAsync(BrowseRequest request, CancellationToken ct = default);
}

public interface IMessageProducer
{
    Task<ProduceResult> ProduceAsync(ProduceRequest request, CancellationToken ct = default);
}

public interface IPayloadDecoder
{
    DecodedPayload Decode(ReadOnlySpan<byte> bytes);

    /// <summary>
    /// Encodes JSON for a registry schema in Confluent wire format. Throws <see cref="FormatException"/> with a readable
    /// message when the JSON doesn't fit the schema.
    /// </summary>
    byte[] EncodeForSchema(int schemaId, string json);
}

/// <summary>Creates a decoder bound to one cluster (so it can use that cluster's Schema Registry).</summary>
public interface IPayloadDecoderFactory
{
    IPayloadDecoder Create(ClusterConnection connection);
}

/// <summary>Compiled filter for one browse session. Not thread-safe; create one per session.</summary>
public interface IMessageFilter
{
    bool Matches(KafkaMessage message);
}

public interface IMessageFilterFactory
{
    /// <returns>A filter, or null when the expression is empty (match everything).</returns>
    IMessageFilter? Create(string? expression);

    /// <returns>null when valid (or empty), else a short error message for the UI.</returns>
    string? Validate(string? expression);
}

/// <summary>Protects secrets at rest (passwords in the connection store).</summary>
public interface ISecretProtector
{
    /// <param name="key">Stable id for this secret (e.g. "&lt;connection id&gt;/sasl"), used as the keychain account.</param>
    /// <returns>What to store in the connections file (a reference, ciphertext, or the value itself).</returns>
    string Protect(string key, string plaintext);
    string Unprotect(string key, string stored);
    /// <summary>Deletes the secret from the keychain, if it lives there.</summary>
    void Remove(string key);
}
