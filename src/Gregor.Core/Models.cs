namespace Gregor.Core;

public enum SecurityProtocolKind { Plaintext, Ssl, SaslPlaintext, SaslSsl }

public enum SaslMechanismKind { Plain, ScramSha256, ScramSha512 }

/// <summary>A saved cluster connection. Secrets live in the connection store, never in ViewModels or DTOs sent to a browser.</summary>
public sealed record ClusterConnection
{
    public Guid Id { get; init; } = Guid.NewGuid();
    public required string Name { get; init; }
    public required string BootstrapServers { get; init; }
    public SecurityProtocolKind SecurityProtocol { get; init; } = SecurityProtocolKind.Plaintext;
    public SaslMechanismKind? SaslMechanism { get; init; }
    public string? SaslUsername { get; init; }
    public string? SaslPassword { get; init; }
    public string? SchemaRegistryUrl { get; init; }

    public override string ToString() => Name;
}

public sealed record TopicInfo(string Name, int PartitionCount, int ReplicationFactor, long MessageCount, bool IsInternal);

public sealed record PartitionInfo(int Partition, int Leader, int Replicas, int InSyncReplicas, long LowOffset, long HighOffset)
{
    public long MessageCount => HighOffset - LowOffset;
}

public sealed record ConsumerGroupInfo(string GroupId, string State, bool IsSimple);

public sealed record ConsumerGroupLag(string GroupId, string Topic, int Partition, long CommittedOffset, long HighOffset)
{
    public long Lag => CommittedOffset < 0 ? HighOffset : Math.Max(0, HighOffset - CommittedOffset);
}

public enum StartFrom { Newest, Oldest, Offset, Timestamp }

public sealed record BrowseRequest
{
    public required Guid ClusterId { get; init; }
    public required string Topic { get; init; }
    public StartFrom StartFrom { get; init; } = StartFrom.Newest;
    /// <summary>Used when StartFrom = Offset (applied to every partition, or only <see cref="Partition"/>).</summary>
    public long? Offset { get; init; }
    /// <summary>Used when StartFrom = Timestamp.</summary>
    public DateTimeOffset? Timestamp { get; init; }
    /// <summary>Restrict to one partition; null = all.</summary>
    public int? Partition { get; init; }
    /// <summary>Max messages returned (after filtering).</summary>
    public int Limit { get; init; } = 500;
    /// <summary>JavaScript boolean expression, e.g. <c>value.status === 'FAILED' &amp;&amp; key.startsWith('order-')</c>.</summary>
    public string? Filter { get; init; }
    /// <summary>Stop reading after scanning this many messages, even if the limit is not reached.</summary>
    public int MaxScanned { get; init; } = 100_000;
}

public enum PayloadFormat { Empty, Json, Text, Binary, SchemaRegistry }

/// <param name="Display">Full, human-friendly form (pretty-printed JSON) for detail views.</param>
/// <param name="Compact">Single-line form for grids/lists; falls back to <paramref name="Display"/>.</param>
public sealed record DecodedPayload(PayloadFormat Format, string Display, int? SchemaId = null, string? Compact = null)
{
    private const int PreviewLength = 300;

    /// <summary>One line, truncated — what a message grid should show.</summary>
    public string Preview
    {
        get
        {
            var line = (Compact ?? Display).ReplaceLineEndings(" ");
            return line.Length <= PreviewLength ? line : line[..PreviewLength] + "…";
        }
    }
}

public sealed record KafkaMessage(
    string Topic,
    int Partition,
    long Offset,
    DateTimeOffset Timestamp,
    DecodedPayload Key,
    DecodedPayload Value,
    IReadOnlyDictionary<string, string> Headers,
    int SizeBytes);

public sealed record ProduceRequest(
    Guid ClusterId,
    string Topic,
    string? Key,
    string? Value,
    IReadOnlyDictionary<string, string>? Headers = null,
    int? Partition = null);

public sealed record ProduceResult(string Topic, int Partition, long Offset, DateTimeOffset Timestamp);
