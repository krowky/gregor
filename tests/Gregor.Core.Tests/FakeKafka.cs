using System.Text;
using Confluent.Kafka;
using Gregor.Core.Kafka;
using NSubstitute;

namespace Gregor.Core.Tests;

/// <summary>
/// One message in a <see cref="FakeLog"/>: its value is <c>{"n":N}</c>, so filters can select on it, unless
/// <see cref="Content"/> gives the exact key, value and headers.
/// </summary>
internal sealed record FakeRecord(int Partition, long Offset, DateTime Timestamp, int N)
{
    public Message<byte[], byte[]>? Content { get; init; }

    public override string ToString() => $"p{Partition}@{Offset}(n={N}, t={Timestamp:HH:mm:ss})";
}

/// <summary>
/// A topic as Kafka keeps it. Offsets can have gaps (compaction, transaction markers), including right before the
/// high watermark; the low watermark can be above 0 (retention); timestamps need not grow with the offset (producers
/// set CreateTime).
/// </summary>
internal sealed class FakeLog(string topic, IReadOnlyDictionary<int, (long Low, long High, IReadOnlyList<FakeRecord> Records)> partitions)
{
    public string Topic { get; } = topic;
    public IReadOnlyDictionary<int, (long Low, long High, IReadOnlyList<FakeRecord> Records)> Partitions { get; } = partitions;
    public IEnumerable<FakeRecord> All => Partitions.Values.SelectMany(p => p.Records);

    public override string ToString() => string.Join("\n", Partitions.OrderBy(p => p.Key).Select(p =>
        $"  partition {p.Key}: low {p.Value.Low}, high {p.Value.High}: {string.Join(" ", p.Value.Records)}"));
}

/// <summary>Serves a <see cref="FakeLog"/> through the client interfaces Core uses. Produced messages are recorded, not stored.</summary>
internal sealed class FakeKafkaClients(FakeLog log, int seed) : IKafkaClientFactory
{
    public static readonly ClusterConnection Connection = new() { Name = "fake", BootstrapServers = "fake:9092" };
    private int _consumers;

    /// <summary>A broker that stops answering: polls come back empty and positions stay unknown.</summary>
    public bool Silent { get; init; }

    /// <summary>Every consumer handed out, to see how it was used.</summary>
    public List<FakeConsumer> Consumers { get; } = [];

    /// <summary>Every message produced through this factory: topic, partition (null = chosen by key) and the message.</summary>
    public List<(string Topic, int? Partition, Message<byte[], byte[]> Message)> Produced { get; } = [];

    public Task<ClusterConnection> GetConnectionAsync(Guid clusterId, CancellationToken ct) => Task.FromResult(Connection);

    public IAdminClient CreateAdmin(ClusterConnection c)
    {
        var admin = Substitute.For<IAdminClient>();
        var partitions = log.Partitions.Keys.Order().Select(p => new PartitionMetadata(p, 1, [1], [1], ErrorCode.NoError)).ToList();
        admin.GetMetadata(log.Topic, Arg.Any<TimeSpan>())
            .Returns(new Metadata([new BrokerMetadata(1, "fake", 9092)], [new TopicMetadata(log.Topic, partitions, ErrorCode.NoError)], 1, "fake"));
        return admin;
    }

    public IConsumer<byte[], byte[]> CreateBrowsingConsumer(ClusterConnection c)
    {
        var consumer = new FakeConsumer(log, seed + 7919 * _consumers++, Silent);
        lock (Consumers) Consumers.Add(consumer);
        return consumer;
    }
    public IProducer<byte[], byte[]> CreateProducer(ClusterConnection c)
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>())
            .Returns(call => Task.FromResult(Deliver(call.ArgAt<string>(0), null, call.ArgAt<Message<byte[], byte[]>>(1))));
        producer.ProduceAsync(Arg.Any<TopicPartition>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>())
            .Returns(call => Task.FromResult(Deliver(call.ArgAt<TopicPartition>(0).Topic, call.ArgAt<TopicPartition>(0).Partition.Value, call.ArgAt<Message<byte[], byte[]>>(1))));
        return producer;
    }

    private DeliveryResult<byte[], byte[]> Deliver(string topic, int? partition, Message<byte[], byte[]> message)
    {
        lock (Produced)
        {
            Produced.Add((topic, partition, message));
            return new DeliveryResult<byte[], byte[]>
            {
                TopicPartitionOffset = new TopicPartitionOffset(topic, partition ?? 0, Produced.Count - 1),
                Message = message,
            };
        }
    }
}

/// <summary>
/// A consumer reading a <see cref="FakeLog"/> the way librdkafka does, including the parts that are easy to get wrong:
/// partitions are served in no particular order; polls come back empty now and then; the end-of-partition event can
/// be missing; the position is unknown until something was fetched; pausing doesn't stop a message already fetched;
/// pause state survives a new assignment; and reading isn't limited to where the caller wants to stop.
/// </summary>
internal sealed class FakeConsumer(FakeLog log, int seed, bool silent) : IConsumer<byte[], byte[]>
{
    private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _emptyInARow, _served;

    /// <summary>Completes when the consumer is disposed.</summary>
    public Task Disposed => _disposed.Task;
    /// <summary>The most polls in a row that brought nothing (a browse that waits for its stall timeout has 60).</summary>
    public int MostEmptyPollsInARow { get; private set; }
    public int Polls { get; private set; }
    /// <summary>Messages handed out so far (read from any thread).</summary>
    public int Served => Volatile.Read(ref _served);

    private readonly Random _random = new(seed);
    private readonly Dictionary<int, long> _positions = [];       // next offset to fetch, per assigned partition
    private readonly HashSet<int> _fetched = [];                  // the position is only known once something was fetched
    private readonly HashSet<int> _eofSent = [];
    private readonly HashSet<int> _paused = [];
    private readonly HashSet<int> _oneMoreAfterPause = [];
    private int _quietInARow;

    public void Assign(IEnumerable<TopicPartitionOffset> partitions)
    {
        _positions.Clear(); _fetched.Clear(); _eofSent.Clear(); _oneMoreAfterPause.Clear();
        foreach (var tpo in partitions)
        {
            if (tpo.Topic != log.Topic || !log.Partitions.ContainsKey(tpo.Partition.Value)) throw new KafkaException(ErrorCode.UnknownTopicOrPart);
            _positions[tpo.Partition.Value] = tpo.Offset.Value;
        }
    }

    public void Unassign() { _positions.Clear(); _fetched.Clear(); _eofSent.Clear(); _oneMoreAfterPause.Clear(); }

    public void Pause(IEnumerable<TopicPartition> partitions)
    {
        foreach (var tp in partitions)
            if (_paused.Add(tp.Partition.Value) && _random.Next(3) == 0) _oneMoreAfterPause.Add(tp.Partition.Value);
    }

    public void Resume(IEnumerable<TopicPartition> partitions)
    {
        foreach (var tp in partitions) { _paused.Remove(tp.Partition.Value); _oneMoreAfterPause.Remove(tp.Partition.Value); }
    }

    public ConsumeResult<byte[], byte[]>? Consume(TimeSpan timeout)
    {
        Polls++;
        var result = silent ? null : Poll();
        _emptyInARow = result is null ? _emptyInARow + 1 : 0;
        MostEmptyPollsInARow = Math.Max(MostEmptyPollsInARow, _emptyInARow);
        if (result is { IsPartitionEOF: false }) Interlocked.Increment(ref _served);
        return result;
    }

    private ConsumeResult<byte[], byte[]>? Poll()
    {
        // Now and then nothing arrives within the poll timeout (never for long: the browser gives up after 15 s).
        if (_quietInARow < 3 && _random.Next(5) == 0) { _quietInARow++; return null; }

        var candidates = _positions.Keys
            .Where(p => (!_paused.Contains(p) || _oneMoreAfterPause.Contains(p)) && HasSomethingFor(p))
            .Order().ToList();
        if (candidates.Count == 0) { _quietInARow++; return null; }
        _quietInARow = 0;

        var partition = candidates[_random.Next(candidates.Count)];
        _oneMoreAfterPause.Remove(partition);
        var (_, high, records) = log.Partitions[partition];
        var position = _positions[partition];
        var next = FirstAtOrAfter(partition, position);
        _fetched.Add(partition);

        if (next is null)
        {
            // Only gaps (e.g. a transaction marker) left before the end: fetching moves past them, then end of partition.
            _positions[partition] = Math.Max(position, high);
            _eofSent.Add(partition);
            // librdkafka reports reaching the end once; model it as sometimes missing so the position check is exercised.
            return _random.Next(4) == 0 ? null : new ConsumeResult<byte[], byte[]>
            {
                TopicPartitionOffset = new TopicPartitionOffset(log.Topic, partition, high),
                IsPartitionEOF = true,
            };
        }

        _positions[partition] = next.Offset + 1;
        return new ConsumeResult<byte[], byte[]>
        {
            TopicPartitionOffset = new TopicPartitionOffset(log.Topic, partition, next.Offset),
            Message = next.Content is { } content ? new Message<byte[], byte[]>
            {
                Key = content.Key,
                Value = content.Value,
                Timestamp = new Timestamp(next.Timestamp, TimestampType.CreateTime),
                Headers = content.Headers,
            } : new Message<byte[], byte[]>
            {
                Key = Encoding.UTF8.GetBytes($"key-{next.N}"),
                Value = Encoding.UTF8.GetBytes($$"""{"n":{{next.N}}}"""),
                Timestamp = new Timestamp(next.Timestamp, TimestampType.CreateTime),
                Headers = [],
            },
        };
    }

    private bool HasSomethingFor(int partition)
    {
        var high = log.Partitions[partition].High;
        var position = _positions[partition];
        return FirstAtOrAfter(partition, position) is not null || position < high || !_eofSent.Contains(partition);
    }

    // Each partition's records by offset, for a binary search: scanning them on every poll made reading a 40,000-message
    // partition quadratic (slow enough to time out on a busy machine).
    private readonly Dictionary<int, FakeRecord[]> _byOffset = [];

    private FakeRecord? FirstAtOrAfter(int partition, long offset)
    {
        if (!_byOffset.TryGetValue(partition, out var records))
            _byOffset[partition] = records = [.. log.Partitions[partition].Records.OrderBy(r => r.Offset)];
        int lo = 0, hi = records.Length;
        while (lo < hi)
        {
            var mid = (lo + hi) / 2;
            if (records[mid].Offset < offset) lo = mid + 1; else hi = mid;
        }
        return lo < records.Length ? records[lo] : null;
    }

    public Offset Position(TopicPartition partition)
        => !silent && _fetched.Contains(partition.Partition.Value) && _positions.TryGetValue(partition.Partition.Value, out var p) ? new Offset(p) : Offset.Unset;

    public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout)
    {
        if (!log.Partitions.TryGetValue(topicPartition.Partition.Value, out var partition)) throw new KafkaException(ErrorCode.UnknownTopicOrPart);
        return new WatermarkOffsets(partition.Low, partition.High);
    }

    /// <summary>Kafka answers with the first offset whose timestamp is at or after the time, or End (-1) if none.</summary>
    public List<TopicPartitionOffset> OffsetsForTimes(IEnumerable<TopicPartitionTimestamp> timestampsToSearch, TimeSpan timeout)
        => timestampsToSearch.Select(t =>
        {
            var hit = log.Partitions[t.Partition.Value].Records.FirstOrDefault(r => r.Timestamp >= t.Timestamp.UtcDateTime);
            return new TopicPartitionOffset(t.TopicPartition, hit is null ? Offset.End : new Offset(hit.Offset));
        }).ToList();

    public void Close() { }
    public void Dispose() => _disposed.TrySetResult();

    // --- Not used by the browser ---
    public ConsumeResult<byte[], byte[]> Consume(int millisecondsTimeout) => throw new NotSupportedException();
    public ConsumeResult<byte[], byte[]> Consume(CancellationToken cancellationToken = default) => throw new NotSupportedException();
    public string MemberId => throw new NotSupportedException();
    public List<TopicPartition> Assignment => throw new NotSupportedException();
    public List<string> Subscription => throw new NotSupportedException();
    public IConsumerGroupMetadata ConsumerGroupMetadata => throw new NotSupportedException();
    public Handle Handle => throw new NotSupportedException();
    public string Name => "fake";
    public int AddBrokers(string brokers) => throw new NotSupportedException();
    public void SetSaslCredentials(string username, string password) => throw new NotSupportedException();
    public void Subscribe(IEnumerable<string> topics) => throw new NotSupportedException();
    public void Subscribe(string topic) => throw new NotSupportedException();
    public void Unsubscribe() => throw new NotSupportedException();
    public void Assign(TopicPartition partition) => throw new NotSupportedException();
    public void Assign(TopicPartitionOffset partition) => throw new NotSupportedException();
    public void Assign(IEnumerable<TopicPartition> partitions) => throw new NotSupportedException();
    public void IncrementalAssign(IEnumerable<TopicPartitionOffset> partitions) => throw new NotSupportedException();
    public void IncrementalAssign(IEnumerable<TopicPartition> partitions) => throw new NotSupportedException();
    public void IncrementalUnassign(IEnumerable<TopicPartition> partitions) => throw new NotSupportedException();
    public void StoreOffset(ConsumeResult<byte[], byte[]> result) => throw new NotSupportedException();
    public void StoreOffset(TopicPartitionOffset offset) => throw new NotSupportedException();
    public List<TopicPartitionOffset> Commit() => throw new NotSupportedException();
    public void Commit(IEnumerable<TopicPartitionOffset> offsets) => throw new NotSupportedException();
    public void Commit(ConsumeResult<byte[], byte[]> result) => throw new NotSupportedException();
    public void Seek(TopicPartitionOffset tpo) => throw new NotSupportedException();
    public List<TopicPartitionOffset> Committed(TimeSpan timeout) => throw new NotSupportedException();
    public List<TopicPartitionOffset> Committed(IEnumerable<TopicPartition> partitions, TimeSpan timeout) => throw new NotSupportedException();
    public WatermarkOffsets GetWatermarkOffsets(TopicPartition topicPartition) => throw new NotSupportedException();
}
