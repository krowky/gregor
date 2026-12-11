using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Gregor.Core.Kafka;

public sealed class ClusterService(KafkaClientFactory factory) : IClusterService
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

    public Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default)
        => Task.Run(() =>
        {
            using var admin = factory.CreateAdmin(connection);
            return admin.GetMetadata(TimeSpan.FromSeconds(8)).Brokers.Count;
        }, ct);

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
}
