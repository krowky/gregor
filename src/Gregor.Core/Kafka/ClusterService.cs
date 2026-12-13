using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Gregor.Core.Kafka;

public sealed class ClusterService(IKafkaClientFactory factory, TimeProvider time) : IClusterService
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    public async Task<IReadOnlyList<TopicInfo>> GetTopicsAsync(Guid clusterId, bool includeInternal = false, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(clusterId, ct);

        // librdkafka calls are blocking; keep them off the UI thread.
        return await Task.Run(() =>
        {
            using var admin = factory.CreateAdmin(conn);
            using var consumer = factory.CreateBrowsingConsumer(conn);
            var metadata = admin.GetMetadata(Timeout);

            var result = new List<TopicInfo>();
            foreach (var t in metadata.Topics.OrderBy(t => t.Topic, StringComparer.OrdinalIgnoreCase))
            {
                ct.ThrowIfCancellationRequested();
                // Convention: leading underscore = internal (__consumer_offsets, _schemas, _confluent-*, connect's _connect-*).
                var isInternal = t.Topic.StartsWith('_');
                if (isInternal && !includeInternal) continue;
                if (t.Error.IsError) continue;

                long count = 0;
                foreach (var p in t.Partitions)
                {
                    var w = consumer.QueryWatermarkOffsets(new TopicPartition(t.Topic, p.PartitionId), Timeout);
                    count += w.High.Value - w.Low.Value;
                }

                var rf = t.Partitions.Count > 0 ? t.Partitions[0].Replicas.Length : 0;
                result.Add(new TopicInfo(t.Topic, t.Partitions.Count, rf, count, isInternal));
            }
            return (IReadOnlyList<TopicInfo>)result;
        }, ct);
    }

    public async Task<IReadOnlyList<PartitionInfo>> GetPartitionsAsync(Guid clusterId, string topic, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(clusterId, ct);
        return await Task.Run(() =>
        {
            using var admin = factory.CreateAdmin(conn);
            using var consumer = factory.CreateBrowsingConsumer(conn);
            var t = admin.GetMetadata(topic, Timeout).Topics.Single();

            return (IReadOnlyList<PartitionInfo>)t.Partitions
                .OrderBy(p => p.PartitionId)
                .Select(p =>
                {
                    var w = consumer.QueryWatermarkOffsets(new TopicPartition(topic, p.PartitionId), Timeout);
                    return new PartitionInfo(p.PartitionId, p.Leader, p.Replicas.Length, p.InSyncReplicas.Length, w.Low.Value, w.High.Value);
                })
                .ToList();
        }, ct);
    }

    public async Task<IReadOnlyList<ConsumerGroupInfo>> GetConsumerGroupsAsync(Guid clusterId, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(clusterId, ct);
        using var admin = factory.CreateAdmin(conn);
        var groups = await admin.ListConsumerGroupsAsync(new ListConsumerGroupsOptions { RequestTimeout = Timeout });

        return groups.Valid
            .Where(g => !g.GroupId.StartsWith("gregor-browser-", StringComparison.Ordinal))
            .OrderBy(g => g.GroupId, StringComparer.OrdinalIgnoreCase)
            .Select(g => new ConsumerGroupInfo(g.GroupId, g.State.ToString(), g.IsSimpleConsumerGroup))
            .ToList();
    }

    public async Task<IReadOnlyList<ConsumerGroupLag>> GetConsumerGroupLagAsync(Guid clusterId, string groupId, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(clusterId, ct);
        return await GetLagAsync(conn, groupId, ct);
    }

    public async Task<ConsumerGroupDetails> GetConsumerGroupDetailsAsync(Guid clusterId, string groupId, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(clusterId, ct);
        using var admin = factory.CreateAdmin(conn);

        var described = await admin.DescribeConsumerGroupsAsync([groupId], new DescribeConsumerGroupsOptions { RequestTimeout = Timeout });
        var group = described.ConsumerGroupDescriptions.Single();
        var lag = await GetLagAsync(conn, groupId, ct);

        return new ConsumerGroupDetails(groupId, group.State.ToString(), group.Members.Count, lag);
    }

    // GetMetadata blocks and can't be interrupted: a cancelled test stops waiting for it and lets it time out on its own.
    public Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default)
        => Task.Run(() =>
        {
            using var admin = factory.CreateAdmin(connection);
            return admin.GetMetadata(TimeSpan.FromSeconds(8)).Brokers.Count;
        }, ct).WaitAsync(ct);

    private async Task<IReadOnlyList<ConsumerGroupLag>> GetLagAsync(ClusterConnection conn, string groupId, CancellationToken ct)
    {
        using var admin = factory.CreateAdmin(conn);

        // null partition list = all partitions the group has committed offsets for
        var offsets = await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(groupId, null)],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = Timeout });

        var committed = offsets.SelectMany(o => o.Partitions).ToList();

        return await Task.Run(() =>
        {
            using var consumer = factory.CreateBrowsingConsumer(conn);
            return (IReadOnlyList<ConsumerGroupLag>)committed
                .OrderBy(p => p.Topic).ThenBy(p => p.Partition.Value)
                .Select(p =>
                {
                    var w = consumer.QueryWatermarkOffsets(p.TopicPartition, Timeout);
                    var c = p.Offset.Value >= 0 ? p.Offset.Value : -1; // Offset.Unset (-1001) → no commit
                    return new ConsumerGroupLag(groupId, p.Topic, p.Partition.Value, c, w.Low.Value, w.High.Value);
                })
                .ToList();
        }, ct);
    }

    // ---------- Reset offsets ----------

    public async Task<ResetPreview> PreviewResetAsync(ResetOffsetsRequest request, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(request.ClusterId, ct);
        return await PreviewAsync(conn, request, ct);
    }

    public async Task<ResetResult> ApplyResetAsync(ResetOffsetsRequest request, ResetPreview confirmedPreview, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(request.ClusterId, ct);

        // Re-check right before writing: the group must still be inactive and nobody may have committed since the preview.
        var fresh = await PreviewAsync(conn, request, ct);
        if (fresh.Blocker is not null) throw new InvalidOperationException(fresh.Blocker);
        var changedSincePreview = confirmedPreview.Rows
            .Where(r => fresh.Rows.FirstOrDefault(f => f.Partition == r.Partition)?.Current != r.Current)
            .Select(r => r.Partition).ToList();
        if (changedSincePreview.Count > 0)
            throw new InvalidOperationException(
                $"Committed offsets changed since the preview (partition {string.Join(", ", changedSincePreview)}). Review the new preview before applying.");

        // Apply exactly what the user confirmed (e.g. "Latest" may have moved since).
        var rows = confirmedPreview.Rows.Where(r => r.Changes).ToList();
        // The last moment to stop with nothing changed: from here on the outcome is recorded whatever happens.
        using var admin = factory.CreateAdmin(conn);
        ct.ThrowIfCancellationRequested();

        Exception? failure = null;
        try
        {
            var toCommit = rows.Where(r => r.New >= 0).Select(r => new TopicPartitionOffset(request.Topic, r.Partition, r.New)).ToList();
            if (toCommit.Count > 0)
                await admin.AlterConsumerGroupOffsetsAsync(
                    [new ConsumerGroupTopicPartitionOffsets(request.GroupId, toCommit)],
                    new AlterConsumerGroupOffsetsOptions { RequestTimeout = Timeout });
            var toDelete = rows.Where(r => r.New < 0).Select(r => new TopicPartition(request.Topic, r.Partition)).ToList();
            if (toDelete.Count > 0)
                await admin.DeleteConsumerGroupOffsetsAsync(request.GroupId, toDelete, new DeleteConsumerGroupOffsetsOptions { RequestTimeout = Timeout });
        }
        catch (Exception ex) { failure = ex; }

        // A failed request may still have changed some partitions (or all, with the answer lost), so a failure is
        // recorded and can be undone like a success. Neither the audit entry nor the undo information depends on the
        // other, or on the caller's token: the offsets have possibly changed by now.
        var at = time.GetUtcNow();
        var log = Storage.GregorPaths.ResetAuditLog;
        var result = new ResetResult(confirmedPreview, rows.ToDictionary(r => r.Partition, r => r.Current), at, log);
        string? auditError = null;
        try
        {
            Directory.CreateDirectory(Path.GetDirectoryName(log)!);
            var entry = System.Text.Json.JsonSerializer.Serialize(new
            {
                at,
                cluster = conn.Name,
                bootstrap = conn.BootstrapServers,
                group = request.GroupId,
                topic = request.Topic,
                strategy = request.Strategy.ToString(),
                outcome = failure is null ? "applied" : $"failed, possibly partly applied: {failure.Message}",
                partitions = rows.Select(r => new { partition = r.Partition, from = r.Current, to = r.New }),
            });
            await File.AppendAllTextAsync(log, entry + Environment.NewLine, CancellationToken.None);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { auditError = ex.Message; }

        result = result with { AuditLogError = auditError };
        if (failure is not null)
            throw new ResetPartlyAppliedException(
                $"The reset failed and may have been partly applied: {failure.Message} Undo puts back the previous offsets.", result, failure);
        return result;
    }

    private async Task<ResetPreview> PreviewAsync(ClusterConnection conn, ResetOffsetsRequest req, CancellationToken ct)
    {
        using var admin = factory.CreateAdmin(conn);

        string state = "Unknown";
        int members = 0;
        try
        {
            var described = await admin.DescribeConsumerGroupsAsync([req.GroupId], new DescribeConsumerGroupsOptions { RequestTimeout = Timeout });
            var g = described.ConsumerGroupDescriptions.Single();
            state = g.State.ToString();
            members = g.Members.Count;
        }
        // A group that doesn't exist yet is fine (the reset creates its commits): brokers answer with state Dead, newer
        // ones may answer GroupIdNotFound. Any other failure (timeout, no permission, broker down) means we don't know
        // whether consumers are running, so the preview fails rather than reporting "0 active members".
        catch (DescribeConsumerGroupsException ex)
            when (ex.Results.ConsumerGroupDescriptions.All(d => d.Error.Code == ErrorCode.GroupIdNotFound)) { }
        catch (Exception ex) when (ex is DescribeConsumerGroupsException or KafkaException)
        {
            var reason = ex is DescribeConsumerGroupsException d
                ? d.Results.ConsumerGroupDescriptions.FirstOrDefault(x => x.Error.IsError)?.Error.Reason ?? d.Message
                : ex.Message;
            throw new InvalidOperationException(
                $"Couldn't check whether {req.GroupId} has active members ({reason}), so the reset can't be previewed or applied. Try again.", ex);
        }

        var topic = admin.GetMetadata(req.Topic, Timeout).Topics.Single();
        if (topic.Error.IsError) throw new KafkaException(topic.Error);
        var partitions = topic.Partitions.Select(p => p.PartitionId)
            .Where(p => req.Partitions is null || req.Partitions.Contains(p))
            .Where(p => req.Strategy != ResetStrategy.Explicit || req.Offsets!.ContainsKey(p))
            .Order().ToList();

        var committedResult = await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(req.GroupId, partitions.Select(p => new TopicPartition(req.Topic, p)).ToList())],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = Timeout });
        var committed = committedResult.SelectMany(r => r.Partitions)
            .ToDictionary(p => p.Partition.Value, p => p.Offset.Value >= 0 ? p.Offset.Value : -1L);

        var rows = await Task.Run(() =>
        {
            using var consumer = factory.CreateBrowsingConsumer(conn);
            Dictionary<int, long>? byTime = null;
            if (req.Strategy == ResetStrategy.ToTimestamp)
            {
                var ts = new Timestamp((req.Timestamp ?? time.GetUtcNow()).UtcDateTime);
                byTime = consumer.OffsetsForTimes(partitions.Select(p => new TopicPartitionTimestamp(req.Topic, p, ts)), Timeout)
                    .ToDictionary(o => o.Partition.Value, o => o.Offset.Value);
            }

            return partitions.Select(p =>
            {
                var w = consumer.QueryWatermarkOffsets(new TopicPartition(req.Topic, p), Timeout);
                long low = w.Low.Value, high = w.High.Value;
                var current = committed.GetValueOrDefault(p, -1);
                var next = ResetTargets.NewOffset(req, p, low, high, current, byTime?[p]);
                return new ResetPreviewRow(p, current, next, low, high);
            }).ToList();
        }, ct);

        string? blocker = members > 0
            ? $"{req.GroupId} has {members} active member{(members == 1 ? "" : "s")}. Stop its consumers first: Kafka only allows resetting the offsets of an inactive group."
            : rows.Count == 0 ? "No partitions selected." : null;

        return new ResetPreview(req.GroupId, req.Topic, state, members, rows, blocker);
    }
}

