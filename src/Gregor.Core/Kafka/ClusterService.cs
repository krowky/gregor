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
                var isInternal = t.Topic.StartsWith("__", StringComparison.Ordinal) || t.Topic.StartsWith("_confluent", StringComparison.Ordinal);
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
                    return new ConsumerGroupLag(groupId, p.Topic, p.Partition.Value, p.Offset.Value, w.High.Value);
                })
                .ToList();
        }, ct);
    }
}
