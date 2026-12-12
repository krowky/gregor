using Gregor.Core.Decoding;
using Gregor.Core.Kafka;

namespace Gregor.Core.Tests;

/// <summary>What is sent for a produce request (exact re-sends are checked by ResendTests in Gregor.Desktop.Tests).</summary>
public class ProduceTests
{
    private static (FakeKafkaClients Kafka, MessageProducer Producer) NewProducer()
    {
        var kafka = new FakeKafkaClients(new FakeLog("orders", new Dictionary<int, (long, long, IReadOnlyList<FakeRecord>)>()), 1);
        return (kafka, new MessageProducer(kafka, new PayloadDecoderFactory(new SchemaRegistryClients())));
    }

    [Fact]
    public async Task No_value_is_a_tombstone_and_an_empty_value_is_not()
    {
        var ct = TestContext.Current.CancellationToken;
        var (kafka, producer) = NewProducer();
        await producer.ProduceAsync(new ProduceRequest(Guid.Empty, "orders", Key: "k", Value: null), ct);
        await producer.ProduceAsync(new ProduceRequest(Guid.Empty, "orders", Key: null, Value: ""), ct);

        Assert.Equal("k"u8.ToArray(), kafka.Produced[0].Message.Key);
        Assert.Null(kafka.Produced[0].Message.Value); // deletes the key on a compacted topic
        Assert.Null(kafka.Produced[1].Message.Key);
        Assert.Equal([], kafka.Produced[1].Message.Value);
    }

    [Fact]
    public async Task A_chosen_partition_is_used_and_headers_are_sent_as_UTF8()
    {
        var ct = TestContext.Current.CancellationToken;
        var (kafka, producer) = NewProducer();
        var result = await producer.ProduceAsync(new ProduceRequest(Guid.Empty, "orders", "k", "v", new Dictionary<string, string> { ["h"] = "é" }, Partition: 3), ct);

        var (topic, partition, message) = Assert.Single(kafka.Produced);
        Assert.Equal(("orders", 3), (topic, partition));
        Assert.Equal(("orders", 3), (result.Topic, result.Partition));
        var header = Assert.Single(message.Headers);
        Assert.Equal("h", header.Key);
        Assert.Equal("é"u8.ToArray(), header.GetValueBytes());
    }
}
