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
    public string? SchemaRegistryUsername { get; init; }
    public string? SchemaRegistryPassword { get; init; }

    public override string ToString() => Name;
}

public sealed record TopicInfo(string Name, int PartitionCount, int ReplicationFactor, long MessageCount, bool IsInternal);

public sealed record PartitionInfo(int Partition, int Leader, int Replicas, int InSyncReplicas, long LowOffset, long HighOffset)
{
    public long MessageCount => HighOffset - LowOffset;
}

public sealed record ConsumerGroupInfo(string GroupId, string State, bool IsSimple);

/// <param name="CommittedOffset">-1 when the group has never committed on this partition.</param>
public sealed record ConsumerGroupLag(string GroupId, string Topic, int Partition, long CommittedOffset, long LowOffset, long HighOffset)
{
    public bool HasCommit => CommittedOffset >= 0;
    public bool HasLag => Lag > 0;
    /// <summary>Messages not yet consumed. Without a commit, everything still retained counts (assumes auto.offset.reset=earliest).</summary>
    public long Lag => HasCommit ? Math.Max(0, HighOffset - CommittedOffset) : HighOffset - LowOffset;
    /// <summary>Where this group would continue reading.</summary>
    public long NextOffset => HasCommit ? Math.Max(CommittedOffset, LowOffset) : LowOffset;
    /// <summary>0..1 share of the retained log already consumed.</summary>
    public double Progress => HighOffset <= LowOffset ? 1 : (double)(NextOffset - LowOffset) / (HighOffset - LowOffset);
}

public sealed record ConsumerGroupDetails(
    string GroupId,
    string State,
    int MemberCount,
    IReadOnlyList<ConsumerGroupLag> Partitions)
{
    public long TotalLag => Partitions.Sum(p => p.Lag);
    public IReadOnlyList<string> Topics => Partitions.Select(p => p.Topic).Distinct().Order().ToList();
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
    /// <summary>
    /// Per-partition start offsets (used with StartFrom = Offset; overrides <see cref="Offset"/>).
    /// Partitions not in the map are skipped. Used by "Browse unconsumed" (a group's next offsets).
    /// </summary>
    public IReadOnlyDictionary<int, long>? StartOffsets { get; init; }
    /// <summary>
    /// Per-partition exclusive upper bound. With StartFrom = Newest this pages backwards:
    /// "the newest messages before these offsets" (Load older). Partitions not in the map read to the high watermark.
    /// </summary>
    public IReadOnlyDictionary<int, long>? EndBefore { get; init; }

    /// <summary>Called once reading finishes, with what was scanned (for paging and "N scanned" in the UI).</summary>
    [System.Text.Json.Serialization.JsonIgnore] public Action<BrowseStats>? OnCompleted { get; init; }
    /// <summary>Max messages returned (after filtering).</summary>
    public int Limit { get; init; } = 500;
    /// <summary>JavaScript boolean expression, e.g. <c>value.status === 'FAILED' &amp;&amp; key.startsWith('order-')</c>.</summary>
    public string? Filter { get; init; }
    /// <summary>Stop reading after scanning this many messages, even if the limit is not reached.</summary>
    public int MaxScanned { get; init; } = 100_000;
}

/// <param name="Ranges">Per partition: first offset scanned (inclusive) and the end bound (exclusive).</param>
public sealed record BrowseStats(int Scanned, int Matched, IReadOnlyDictionary<int, (long Start, long End)> Ranges)
{
    /// <summary>EndBefore for the next "Load older" page: everything below what was scanned. Empty/skipped partitions → 0.</summary>
    public IReadOnlyDictionary<int, long> OlderPageBounds(IEnumerable<int> allPartitions)
        => allPartitions.ToDictionary(p => p, p => Ranges.TryGetValue(p, out var r) ? r.Start : 0L);

    public bool HasOlder => Ranges.Values.Any(r => r.Start > 0);
}

public enum PayloadFormat { Empty, Json, Text, Binary, Avro, JsonSchema, Protobuf, SchemaRegistry }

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
    int SizeBytes)
{
    /// <summary>Original bytes, so a message can be re-sent exactly (e.g. Avro). Not sent over the wire to web clients.</summary>
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawKey { get; init; }
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawValue { get; init; }
}

public sealed record ProduceRequest(
    Guid ClusterId,
    string Topic,
    string? Key,
    string? Value,
    IReadOnlyDictionary<string, string>? Headers = null,
    int? Partition = null)
{
    /// <summary>When set, sent as-is instead of the UTF-8 <see cref="Key"/>/<see cref="Value"/> (exact re-send of binary/Avro messages).</summary>
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawKey { get; init; }
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawValue { get; init; }
}

public sealed record ProduceResult(string Topic, int Partition, long Offset, DateTimeOffset Timestamp);
