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
}
