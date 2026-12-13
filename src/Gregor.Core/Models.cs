using System.Text.Json.Serialization;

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

    /// <summary>
    /// Set by the store when a saved password couldn't be read (a locked keychain, a file from another OS): the
    /// password reads as null. Saving the connection with the password still null keeps the saved one.
    /// </summary>
    [JsonIgnore] public bool SaslPasswordUnreadable { get; init; }
    /// <inheritdoc cref="SaslPasswordUnreadable"/>
    [JsonIgnore] public bool SchemaRegistryPasswordUnreadable { get; init; }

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
    /// <summary>0..1 share of the retained log already consumed (a commit past the end, after a truncation, counts as 1).</summary>
    public double Progress => HighOffset <= LowOffset ? 1 : Math.Min(1, (double)(NextOffset - LowOffset) / (HighOffset - LowOffset));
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

    /// <summary>Called from the reading thread about every 20,000 scanned messages: (scanned, matched).</summary>
    [System.Text.Json.Serialization.JsonIgnore] public Action<int, int>? OnProgress { get; init; }
    /// <summary>Max messages returned (after filtering).</summary>
    public int Limit { get; init; } = 500;
    /// <summary>JavaScript boolean expression, e.g. <c>value.status === 'FAILED' &amp;&amp; key.startsWith('order-')</c>.</summary>
    public string? Filter { get; init; }
    /// <summary>Stop reading after scanning this many messages, even if the limit is not reached.</summary>
    public int MaxScanned { get; init; } = 100_000;
}

/// <param name="Ranges">Per partition: where reading started (inclusive) and the end bound (exclusive). For "Newest", Start
/// is where the next "Load older" page continues: every match from there up was returned, nothing below it was.</param>
/// <param name="HasOlder">Whether any partition has messages below its Start that are still in the log.</param>
public sealed record BrowseStats(int Scanned, int Matched, IReadOnlyDictionary<int, (long Start, long End)> Ranges, bool HasOlder)
{
    /// <summary>EndBefore for the next "Load older" page: everything below what was scanned. Empty/skipped partitions → 0.</summary>
    public IReadOnlyDictionary<int, long> OlderPageBounds(IEnumerable<int> allPartitions)
        => allPartitions.ToDictionary(p => p, p => Ranges.TryGetValue(p, out var r) ? r.Start : 0L);
}

/// <summary><see cref="Empty"/> is a zero-length key or value; <see cref="Null"/> a missing one (a null value is a tombstone).</summary>
public enum PayloadFormat { Empty, Json, Text, Binary, Avro, JsonSchema, Protobuf, SchemaRegistry, Null }

/// <summary>
/// A decoded key or value. Only the compact <see cref="Text"/> is stored (memory matters at 100k+ messages);
/// the pretty-printed <see cref="Display"/> is computed on demand for the one message being inspected.
/// </summary>
public sealed record DecodedPayload(PayloadFormat Format, string Text, int? SchemaId = null)
{
    private const int PreviewLength = 300;
    private static readonly System.Text.Json.JsonSerializerOptions Pretty = new() { WriteIndented = true };

    public bool IsJson => Format is PayloadFormat.Json or PayloadFormat.Avro or PayloadFormat.JsonSchema or PayloadFormat.Protobuf
        && Text.Length > 0 && Text[0] is '{' or '[';

    /// <summary>Human-friendly form: pretty-printed JSON for JSON-like formats, else the text.</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public string Display
    {
        get
        {
            if (!IsJson) return Text;
            try
            {
                using var doc = System.Text.Json.JsonDocument.Parse(Text);
                return System.Text.Json.JsonSerializer.Serialize(doc.RootElement, Pretty);
            }
            // Not only JsonException: JSON the parser accepts can still fail to write, e.g. an escaped lone surrogate
            // ("\uD800") throws InvalidOperationException. The payload is someone else's, so any failure shows it as is.
            catch (Exception) { return Text; }
        }
    }

    /// <summary>Single-line form (same as <see cref="Text"/>).</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public string Compact => Text;

    /// <summary>One line, truncated — what a message grid shows.</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public string Preview
    {
        get
        {
            var t = Text.Length > PreviewLength * 2 ? Text[..(PreviewLength * 2)] : Text;
            var line = t.ReplaceLineEndings(" ");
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
    /// <summary>
    /// Original bytes, so the message can be re-sent exactly. Null when they are the UTF-8 of <see cref="DecodedPayload.Text"/>
    /// (most JSON and text: saves memory); kept for Avro, Protobuf and binary, for JSON that was reformatted or trimmed for
    /// display, and for text longer than the part shown. Not sent to web clients.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawKey { get; init; }
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawValue { get; init; }

    /// <summary>
    /// All headers as sent, in order, when <see cref="Headers"/> can't show them exactly: a key repeated, a value missing or
    /// not UTF-8. Null otherwise (saves memory). Not sent to web clients.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore] public IReadOnlyList<MessageHeader>? RawHeaders { get; init; }
}

/// <summary>A Kafka record header. Keys may repeat; the value may be missing (null) or any bytes.</summary>
public sealed record MessageHeader(string Key, byte[]? Value);

public sealed record ProduceRequest(
    Guid ClusterId,
    string Topic,
    string? Key,
    string? Value,
    IReadOnlyDictionary<string, string>? Headers = null,
    int? Partition = null)
{
    /// <summary>
    /// With a schema id, <see cref="Value"/> (JSON) is encoded for that Schema Registry schema before sending:
    /// Avro is converted to Avro binary; JSON Schema is sent as JSON. (Protobuf editing is not supported.)
    /// </summary>
    public int? ValueSchemaId { get; init; }

    /// <summary>When set, sent as-is instead of the UTF-8 <see cref="Key"/>/<see cref="Value"/> (exact re-send of binary/Avro messages).</summary>
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawKey { get; init; }
    [System.Text.Json.Serialization.JsonIgnore] public byte[]? RawValue { get; init; }

    /// <summary>When set, sent as-is, in order, instead of <see cref="Headers"/> (repeated keys, missing or binary values).</summary>
    [System.Text.Json.Serialization.JsonIgnore] public IReadOnlyList<MessageHeader>? RawHeaders { get; init; }
}

public sealed record ProduceResult(string Topic, int Partition, long Offset, DateTimeOffset Timestamp);

public enum ResetStrategy { Earliest, Latest, ToOffset, ToTimestamp, ShiftBy, Explicit }

/// <summary>Where to move a consumer group's committed offsets for one topic.</summary>
public sealed record ResetOffsetsRequest
{
    public required Guid ClusterId { get; init; }
    public required string GroupId { get; init; }
    public required string Topic { get; init; }
    public ResetStrategy Strategy { get; init; } = ResetStrategy.Latest;
    /// <summary>ToOffset: the offset for every selected partition.</summary>
    public long? Offset { get; init; }
    public DateTimeOffset? Timestamp { get; init; }
    /// <summary>ShiftBy: negative = re-process that many messages, positive = skip ahead.</summary>
    public long? Shift { get; init; }
    /// <summary>Explicit: exact offset per partition (-1 = remove the commit). Used by Undo.</summary>
    public IReadOnlyDictionary<int, long>? Offsets { get; init; }
    /// <summary>Partitions to change; null = all partitions of the topic.</summary>
    public IReadOnlyList<int>? Partitions { get; init; }
}

/// <param name="Current">-1 when the group has no commit on this partition.</param>
/// <param name="New">-1 means the commit will be removed (only from Undo).</param>
public sealed record ResetPreviewRow(int Partition, long Current, long New, long Low, long High)
{
    public long LagBefore => Current < 0 ? High - Low : Math.Max(0, High - Current);
    public long LagAfter => New < 0 ? High - Low : Math.Max(0, High - New);
    /// <summary>Positive = messages that will be processed again; negative = messages that will be skipped.</summary>
    public long Delta => LagAfter - LagBefore;
    public bool Changes => New != Current;
}

/// <param name="Blocker">Why the reset can't be applied now (e.g. active members), or null.</param>
public sealed record ResetPreview(string GroupId, string Topic, string GroupState, int MemberCount, IReadOnlyList<ResetPreviewRow> Rows, string? Blocker)
{
    public long Reprocessed => Rows.Where(r => r.Delta > 0).Sum(r => r.Delta);
    public long Skipped => -Rows.Where(r => r.Delta < 0).Sum(r => r.Delta);
    public bool CanApply => Blocker is null && Rows.Any(r => r.Changes);
}

/// <summary>Result of an applied reset, with the previous offsets so it can be undone.</summary>
public sealed record ResetResult(ResetPreview Applied, IReadOnlyDictionary<int, long> PreviousOffsets, DateTimeOffset AppliedAt, string AuditLogPath)
{
    /// <summary>Why the audit entry couldn't be written, or null when it was.</summary>
    public string? AuditLogError { get; init; }
}

/// <summary>
/// A reset whose requests to Kafka failed after they were sent: some partitions (or all) may have changed.
/// <see cref="Result"/> holds the previous offsets, so it can be undone.
/// </summary>
public sealed class ResetPartlyAppliedException(string message, ResetResult result, Exception inner) : Exception(message, inner)
{
    public ResetResult Result { get; } = result;
}
