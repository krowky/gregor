using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Channels;
using Confluent.Kafka;

namespace Gregor.Core.Kafka;

/// <summary>
/// Reads a bounded range of a topic. The blocking librdkafka consume loop runs on a dedicated thread
/// and pushes into a bounded Channel; callers get an IAsyncEnumerable (works for Avalonia and SignalR alike).
/// Stops when every partition reaches the high watermark captured at start, the limit is hit, or ct is cancelled.
/// </summary>
public sealed class MessageBrowser(
    KafkaClientFactory factory,
    IPayloadDecoderFactory decoderFactory,
    IMessageFilterFactory filterFactory) : IMessageBrowser
{
    private static readonly TimeSpan MetadataTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan PollTimeout = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(15);

    public async IAsyncEnumerable<KafkaMessage> BrowseAsync(BrowseRequest request, [EnumeratorCancellation] CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(request.ClusterId, ct);
        // Compile the filter up front so syntax errors surface before we start reading.
        var filter = filterFactory.Create(request.Filter);
        var decoder = decoderFactory.Create(conn);

        var channel = Channel.CreateBounded<KafkaMessage>(new BoundedChannelOptions(1_000)
        {
            SingleReader = true,
            SingleWriter = true,
            FullMode = BoundedChannelFullMode.Wait,
        });

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var worker = Task.Factory.StartNew(
            () => ConsumeLoop(conn, request, filter, decoder, channel.Writer, linked.Token),
            linked.Token, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        try
        {
            await foreach (var msg in channel.Reader.ReadAllAsync(ct))
            {
                // ReadAllAsync drains already-buffered items without checking the token, so check per item.
                ct.ThrowIfCancellationRequested();
                yield return msg;
            }

            await worker; // propagate worker exceptions
        }
        finally
        {
            linked.Cancel(); // consumer stopped iterating early → stop the worker
        }
    }

    private void ConsumeLoop(ClusterConnection conn, BrowseRequest req, IMessageFilter? filter, IPayloadDecoder decoder, ChannelWriter<KafkaMessage> writer, CancellationToken ct)
    {
        Exception? error = null;
        try
        {
            using var consumer = factory.CreateBrowsingConsumer(conn);
            var (assignments, endOffsets, lows) = ResolveStartPositions(conn, consumer, req);
            var ranges = assignments.ToDictionary(a => a.Partition.Value, a => (Start: a.Offset.Value, End: endOffsets[a.Partition.Value]));
            int emitted = 0, scanned = 0;

            // "Newest" with a filter: the newest N messages may hold no match, so step backwards in growing windows
            // until we have Limit matches, hit MaxScanned, or reach the start of the log. Each window is read
            // oldest→newest, so windows are read whole and only then is the newest Limit kept.
            var backward = req.StartFrom == StartFrom.Newest && filter is not null;
            if (!backward)
            {
                if (assignments.Count > 0)
                    ScanWindow(consumer, assignments, endOffsets, req, filter, decoder,
                        m => { writer.WriteAsync(m, ct).AsTask().GetAwaiter().GetResult(); emitted++; },
                        () => emitted >= req.Limit, ref scanned, ct);
            }
            else
            {
                var collected = new List<KafkaMessage>();
                var window = assignments.Count == 0 ? 0 : (long)Math.Ceiling(req.Limit / (double)assignments.Count);
                while (assignments.Count > 0 && !ct.IsCancellationRequested)
                {
                    ScanWindow(consumer, assignments, endOffsets, req, filter, decoder, collected.Add, () => false, ref scanned, ct);
                    if (collected.Count >= req.Limit || scanned >= req.MaxScanned) break;

                    window = Math.Min(window * 4, 100_000);
                    assignments = [];
                    endOffsets = [];
                    foreach (var (p, r) in ranges.ToList())
                    {
                        if (r.Start <= lows[p]) continue;
                        var start = Math.Max(lows[p], r.Start - window);
                        assignments.Add(new TopicPartitionOffset(req.Topic, p, start));
                        endOffsets[p] = r.Start;
                        ranges[p] = (start, r.End);
                    }
                }

                var kept = collected.OrderByDescending(m => m.Timestamp).ThenByDescending(m => m.Offset).Take(req.Limit).ToList();
                var dropped = collected.Except(kept).ToList();
                // "Load older" must still find matches we read but didn't return: start it just above them.
                foreach (var p in ranges.Keys.ToList())
                {
                    var keptMin = kept.Where(m => m.Partition == p).Select(m => (long?)m.Offset).Min();
                    var droppedMax = dropped.Where(m => m.Partition == p).Select(m => (long?)m.Offset).Max();
                    if (keptMin is long km) ranges[p] = (km, ranges[p].End);
                    else if (droppedMax is long dm) ranges[p] = (dm + 1, ranges[p].End);
                }
                foreach (var m in kept)
                {
                    ct.ThrowIfCancellationRequested();
                    writer.WriteAsync(m, ct).AsTask().GetAwaiter().GetResult();
                    emitted++;
                }
            }

            consumer.Close();
            req.OnCompleted?.Invoke(new BrowseStats(scanned, emitted, ranges));
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) { error = ex; }
        finally { writer.TryComplete(error); }
    }

    /// <summary>Reads each assigned partition from its start offset up to (excluding) its end offset.</summary>
    private static void ScanWindow(
        IConsumer<byte[], byte[]> consumer, List<TopicPartitionOffset> assignments, Dictionary<int, long> endOffsets,
        BrowseRequest req, IMessageFilter? filter, IPayloadDecoder decoder, Action<KafkaMessage> sink, Func<bool> limitReached,
        ref int scanned, CancellationToken ct)
    {
        consumer.Assign(assignments);
        // Pause state can survive re-assignment (librdkafka keeps it per partition), so resume explicitly.
        consumer.Resume(assignments.Select(a => a.TopicPartition));
        var remaining = new HashSet<int>(assignments.Select(a => a.Partition.Value));
        var quietPolls = 0;

        void Done(int partition)
        {
            if (remaining.Remove(partition))
                consumer.Pause([new TopicPartition(req.Topic, partition)]); // stop fetching past the window
        }

        var matched = 0;
        while (remaining.Count > 0 && !limitReached() && scanned < req.MaxScanned && !ct.IsCancellationRequested)
        {
            var result = consumer.Consume(PollTimeout);
            if (result is null)
            {
                // Offsets can have gaps (transaction markers, compaction), so the message at end-1 may never come.
                // When polls go quiet, a partition whose position reached its end is done.
                foreach (var p in remaining.ToList())
                    if (consumer.Position(new TopicPartition(req.Topic, p)).Value >= endOffsets[p]) Done(p);
                // Safety net: nothing at all for StallTimeout → stop instead of waiting forever.
                if (++quietPolls * PollTimeout.TotalMilliseconds >= StallTimeout.TotalMilliseconds)
                    foreach (var p in remaining.ToList()) Done(p);
                continue;
            }
            quietPolls = 0;

            var partition = result.Partition.Value;
            if (result.IsPartitionEOF) { Done(partition); continue; }
            if (!remaining.Contains(partition) || result.Offset.Value >= endOffsets[partition]) { Done(partition); continue; }
            if (result.Offset.Value >= endOffsets[partition] - 1) Done(partition);

            scanned++;
            if (scanned % 20_000 == 0) req.OnProgress?.Invoke(scanned, matched);
            var msg = Map(result, decoder);
            if (filter is not null && !filter.Matches(msg)) continue;

            // The streaming sink blocks when the reader is slow (back-pressure for UI/websocket).
            sink(msg);
            matched++;
        }
        consumer.Unassign();
    }

    private (List<TopicPartitionOffset> Assignments, Dictionary<int, long> EndOffsets, Dictionary<int, long> Lows) ResolveStartPositions(
        ClusterConnection conn, IConsumer<byte[], byte[]> consumer, BrowseRequest req)
    {
        List<int> partitionIds;
        if (req.Partition is int single)
        {
            partitionIds = [single];
        }
        else if (req.StartFrom == StartFrom.Offset && req.StartOffsets is { Count: > 0 } starts)
        {
            partitionIds = starts.Keys.Order().ToList();
        }
        else
        {
            using var admin = factory.CreateAdmin(conn);
            var topic = admin.GetMetadata(req.Topic, MetadataTimeout).Topics.Single();
            if (topic.Error.IsError) throw new KafkaException(topic.Error);
            partitionIds = topic.Partitions.Select(p => p.PartitionId).Order().ToList();
        }

        var watermarks = partitionIds.ToDictionary(
            p => p,
            p => consumer.QueryWatermarkOffsets(new TopicPartition(req.Topic, p), MetadataTimeout));

        // For "newest", take an even share of the limit from each partition.
        // (With a filter you may get fewer than Limit matches — the user can then page further back.)
        var perPartition = Math.Max(1, (int)Math.Ceiling(req.Limit / (double)Math.Max(1, partitionIds.Count)));

        Dictionary<int, long>? timestampOffsets = null;
        if (req.StartFrom == StartFrom.Timestamp)
        {
            var ts = new Timestamp((req.Timestamp ?? DateTimeOffset.UtcNow).UtcDateTime);
            timestampOffsets = consumer
                .OffsetsForTimes(partitionIds.Select(p => new TopicPartitionTimestamp(req.Topic, p, ts)), MetadataTimeout)
                .ToDictionary(o => o.Partition.Value, o => o.Offset.Value);
        }

        var assignments = new List<TopicPartitionOffset>();
        var endOffsets = new Dictionary<int, long>();

        foreach (var p in partitionIds)
        {
            long low = watermarks[p].Low.Value, high = watermarks[p].High.Value;
            // "Load older": read only below the oldest offset already shown.
            if (req.EndBefore is not null && req.EndBefore.TryGetValue(p, out var endBefore))
                high = Math.Min(high, endBefore);
            if (high <= low) continue; // empty partition (or nothing older left)

            long start = req.StartFrom switch
            {
                StartFrom.Oldest => low,
                StartFrom.Newest => Math.Max(low, high - perPartition),
                StartFrom.Offset => Math.Clamp(
                    req.StartOffsets is not null && req.StartOffsets.TryGetValue(p, out var so) ? so : req.Offset ?? low, low, high),
                // OffsetsForTimes returns -1 (End) when no message is at/after the timestamp.
                StartFrom.Timestamp => timestampOffsets![p] < 0 ? high : Math.Max(low, timestampOffsets[p]),
                _ => low,
            };

            if (start >= high) continue;
            assignments.Add(new TopicPartitionOffset(req.Topic, p, start));
            endOffsets[p] = high;
        }

        return (assignments, endOffsets, watermarks.ToDictionary(w => w.Key, w => w.Value.Low.Value));
    }

    private static bool IsText(DecodedPayload p) => p.Format is PayloadFormat.Json or PayloadFormat.Text or PayloadFormat.Empty;

    private static KafkaMessage Map(ConsumeResult<byte[], byte[]> r, IPayloadDecoder decoder)
    {
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        if (r.Message.Headers is { } hs)
            foreach (var h in hs)
                headers[h.Key] = h.GetValueBytes() is { } b ? Encoding.UTF8.GetString(b) : "";

        var key = decoder.Decode(r.Message.Key ?? []);
        var value = decoder.Decode(r.Message.Value ?? []);
        var keyLen = r.Message.Key?.Length ?? 0;
        var valLen = r.Message.Value?.Length ?? 0;

        return new KafkaMessage(
            r.Topic,
            r.Partition.Value,
            r.Offset.Value,
            r.Message.Timestamp.UtcDateTime,
            key,
            value,
            headers,
            keyLen + valLen)
        {
            RawKey = IsText(key) ? null : r.Message.Key,
            RawValue = IsText(value) ? null : r.Message.Value,
        };
    }
}
