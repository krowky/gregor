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
    IKafkaClientFactory factory,
    IPayloadDecoderFactory decoderFactory,
    IMessageFilterFactory filterFactory,
    TimeProvider time) : IMessageBrowser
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
            bool hasOlder;

            if (req.StartFrom != StartFrom.Newest)
            {
                if (assignments.Count > 0)
                    ScanWindow(consumer, assignments, endOffsets, req, filter, decoder,
                        m => { writer.WriteAsync(m, ct).AsTask().GetAwaiter().GetResult(); emitted++; },
                        () => emitted >= req.Limit, req.MaxScanned, ref scanned, ct);
                hasOlder = ranges.Any(r => r.Value.Start > lows[r.Key]);
            }
            else
            {
                var kept = ReadNewest(consumer, endOffsets, lows, req, filter, decoder, ref scanned, ct, out var bounds);
                foreach (var m in kept)
                {
                    ct.ThrowIfCancellationRequested();
                    writer.WriteAsync(m, ct).AsTask().GetAwaiter().GetResult();
                    emitted++;
                }
                ranges = bounds.ToDictionary(b => b.Key, b => (Start: b.Value, End: endOffsets[b.Key]));
                hasOlder = bounds.Any(b => b.Value > lows[b.Key]);
            }

            consumer.Close();
            req.OnCompleted?.Invoke(new BrowseStats(scanned, emitted, ranges, hasOlder));
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) { error = ex; }
        finally { writer.TryComplete(error); }
    }

    /// <summary>
    /// "Newest" (and "Load older"): the newest <see cref="BrowseRequest.Limit"/> matches below each partition's end.
    /// Steps backwards in growing windows until there are enough matches, the scan limit is used up, or the log starts.
    /// </summary>
    /// <param name="bounds">Per partition, where the next "Load older" page has to continue: every match at or above
    /// it was returned now (or on an earlier page) and nothing below it was.</param>
    private static List<KafkaMessage> ReadNewest(
        IConsumer<byte[], byte[]> consumer, Dictionary<int, long> endOffsets, Dictionary<int, long> lows, BrowseRequest req,
        IMessageFilter? filter, IPayloadDecoder decoder, ref int scanned, CancellationToken ct, out Dictionary<int, long> bounds)
    {
        // Everything from a partition's bound up to its end has been read; it starts at the end (nothing read yet).
        var bound = bounds = new Dictionary<int, long>(endOffsets);
        var maxScanned = Math.Max(1, req.MaxScanned);
        var collected = new List<KafkaMessage>();
        long? window = null; // per partition; the first window takes an even share of Limit, later ones grow

        while (!ct.IsCancellationRequested && collected.Count < req.Limit && scanned < maxScanned)
        {
            var open = bound.Where(b => b.Value > lows[b.Key]).Select(b => b.Key).Order().ToList();
            if (open.Count == 0) break;

            // A window is always read whole: a partly read window would leave a hole that no later page could reach
            // (pages continue below the bound). So never plan more offsets than the scan limit has left; with offset
            // gaps a window holds at most as many messages as offsets.
            var left = maxScanned - scanned;
            var planned = new Dictionary<int, long>();
            foreach (var (p, i) in open.Select((p, i) => (p, i)))
            {
                // Even shares, the remainder going to the first partitions, so neither the limit nor the scan limit
                // is overshot or missed by rounding.
                var share = Math.Min(left / open.Count + (i < left % open.Count ? 1 : 0),
                    window ??= Math.Max(1, (long)Math.Ceiling(req.Limit / (double)open.Count)));
                var size = Math.Min(share, bound[p] - lows[p]);
                if (size > 0) planned[p] = size;
            }

            var assignments = planned.Select(x => new TopicPartitionOffset(req.Topic, x.Key, bound[x.Key] - x.Value)).ToList();
            var windowEnds = planned.ToDictionary(x => x.Key, x => bound[x.Key]);
            ScanWindow(consumer, assignments, windowEnds, req, filter, decoder, collected.Add, () => false, int.MaxValue, ref scanned, ct);
            foreach (var (p, size) in planned) bound[p] -= size;
            window = Math.Min(window!.Value * 4, 100_000);
        }

        // Keep Limit messages, the newest by time: drop, one by one, the oldest end of a partition that has the oldest
        // timestamp. Within a partition what is kept stays a run of its newest matches (by offset; producers can set
        // timestamps out of order), so everything dropped is below what is kept, and the next "Load older" page, which
        // reads below the bound, finds it.
        var byPartition = collected.GroupBy(m => m.Partition).ToDictionary(g => g.Key, g => g.OrderBy(m => m.Offset).ToList());
        var droppedCount = byPartition.Keys.ToDictionary(p => p, _ => 0);
        var oldestEnds = new PriorityQueue<int, (DateTimeOffset, long)>();
        foreach (var (p, list) in byPartition) oldestEnds.Enqueue(p, (list[0].Timestamp, list[0].Offset));
        for (var excess = collected.Count - req.Limit; excess > 0; excess--)
        {
            var p = oldestEnds.Dequeue();
            var list = byPartition[p];
            var dropped = ++droppedCount[p];
            bound[p] = list[dropped - 1].Offset + 1;
            if (dropped < list.Count) oldestEnds.Enqueue(p, (list[dropped].Timestamp, list[dropped].Offset));
        }
        return byPartition.SelectMany(x => x.Value.Skip(droppedCount[x.Key])).ToList();
    }

    /// <summary>Reads each assigned partition from its start offset up to (excluding) its end offset.</summary>
    private static void ScanWindow(
        IConsumer<byte[], byte[]> consumer, List<TopicPartitionOffset> assignments, Dictionary<int, long> endOffsets,
        BrowseRequest req, IMessageFilter? filter, IPayloadDecoder decoder, Action<KafkaMessage> sink, Func<bool> limitReached,
        int maxScanned, ref int scanned, CancellationToken ct)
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
        while (remaining.Count > 0 && !limitReached() && scanned < maxScanned && !ct.IsCancellationRequested)
        {
            var result = consumer.Consume(PollTimeout);
            if (result is null)
            {
                // Offsets can have gaps (transaction markers, compaction), so the message at end-1 may never come.
                // When polls go quiet, a partition whose position reached its end is done.
                foreach (var p in remaining.ToList())
                    if (consumer.Position(new TopicPartition(req.Topic, p)).Value >= endOffsets[p]) Done(p);
                // Safety net: nothing at all for StallTimeout → stop instead of waiting forever. With an error, not as if
                // the partitions were read: "Load older" continues below what it was told was read, so a window that
                // was cut short would leave a hole no later page reaches.
                if (remaining.Count > 0 && ++quietPolls * PollTimeout.TotalMilliseconds >= StallTimeout.TotalMilliseconds)
                    throw new TimeoutException(
                        $"Kafka sent nothing for {StallTimeout.TotalSeconds:0} s while partition{(remaining.Count == 1 ? "" : "s")} "
                        + $"{string.Join(", ", remaining.Order())} still had messages to read, so the read stopped. "
                        + "A transaction left open on the topic holds messages back like this.");
                continue;
            }
            quietPolls = 0;

            var partition = result.Partition.Value;
            if (result.IsPartitionEOF) { Done(partition); continue; }
            if (!remaining.Contains(partition) || result.Offset.Value >= endOffsets[partition]) { Done(partition); continue; }
            if (result.Offset.Value >= endOffsets[partition] - 1) Done(partition);

            scanned++;
            var msg = Map(result, decoder);
            if (filter is null || filter.Matches(msg))
            {
                // The streaming sink blocks when the reader is slow (back-pressure for UI/websocket).
                sink(msg);
                matched++;
            }
            if (scanned % 20_000 == 0) req.OnProgress?.Invoke(scanned, matched);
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

        Dictionary<int, long>? timestampOffsets = null;
        if (req.StartFrom == StartFrom.Timestamp)
        {
            var ts = new Timestamp((req.Timestamp ?? time.GetUtcNow()).UtcDateTime);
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
                StartFrom.Newest => low, // ReadNewest plans its own windows below the end; only the range is used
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

    private static readonly DecodedPayload Missing = new(PayloadFormat.Null, "");
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static KafkaMessage Map(ConsumeResult<byte[], byte[]> r, IPayloadDecoder decoder)
    {
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        var exact = true;
        if (r.Message.Headers is { } hs)
            foreach (var h in hs)
            {
                var bytes = h.GetValueBytes();
                string text;
                if (bytes is null) { text = ""; exact = false; }
                else
                {
                    try { text = StrictUtf8.GetString(bytes); }
                    catch (DecoderFallbackException) { text = Encoding.UTF8.GetString(bytes); exact = false; }
                }
                if (!headers.TryAdd(h.Key, text)) { headers[h.Key] = text; exact = false; }
            }

        // Kafka tells a missing key or value (a null value is a tombstone) from an empty one; so must a re-send.
        var key = r.Message.Key is null ? Missing : decoder.Decode(r.Message.Key);
        var value = r.Message.Value is null ? Missing : decoder.Decode(r.Message.Value);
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
            RawKey = RawUnlessText(key, r.Message.Key),
            RawValue = RawUnlessText(value, r.Message.Value),
            RawHeaders = exact ? null : r.Message.Headers!.Select(h => new MessageHeader(h.Key, h.GetValueBytes())).ToList(),
        };
    }

    /// <summary>The bytes, unless they are exactly the UTF-8 of the decoded text (then keeping them would only cost memory).</summary>
    private static byte[]? RawUnlessText(DecodedPayload p, byte[]? bytes)
    {
        if (bytes is not { Length: > 0 }) return null;
        if (p.Format is not (PayloadFormat.Json or PayloadFormat.Text)) return bytes;
        return IsUtf8Of(p.Text, bytes) ? null : bytes;
    }

    private static bool IsUtf8Of(string text, ReadOnlySpan<byte> bytes)
    {
        if (Encoding.UTF8.GetByteCount(text) != bytes.Length) return false;
        var rented = bytes.Length <= 1024 ? null : System.Buffers.ArrayPool<byte>.Shared.Rent(bytes.Length);
        try
        {
            Span<byte> buffer = rented is null ? stackalloc byte[1024] : rented;
            var n = Encoding.UTF8.GetBytes(text, buffer);
            return buffer[..n].SequenceEqual(bytes);
        }
        finally
        {
            if (rented is not null) System.Buffers.ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
