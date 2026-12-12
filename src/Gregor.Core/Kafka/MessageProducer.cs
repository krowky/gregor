using System.Text;
using Confluent.Kafka;

namespace Gregor.Core.Kafka;

/// <summary>Produces messages: UTF-8 text, JSON encoded for a registry schema, or exact bytes. Creates a producer per call — fine for a UI tool; pool it if you add bulk replay.</summary>
public sealed class MessageProducer(IKafkaClientFactory factory, IPayloadDecoderFactory decoders) : IMessageProducer
{
    public async Task<ProduceResult> ProduceAsync(ProduceRequest request, CancellationToken ct = default)
    {
        var conn = await factory.GetConnectionAsync(request.ClusterId, ct);
        using var producer = factory.CreateProducer(conn);

        var message = new Message<byte[], byte[]>
        {
            Key = request.RawKey ?? (request.Key is null ? null! : Encoding.UTF8.GetBytes(request.Key)),
            Value = request.RawValue
                ?? (request.ValueSchemaId is int id && request.Value is not null ? decoders.Create(conn).EncodeForSchema(id, request.Value) : null)
                ?? (request.Value is null ? null! : Encoding.UTF8.GetBytes(request.Value)),
            Headers = new Headers(),
        };
        if (request.RawHeaders is { } raw)
            foreach (var h in raw) message.Headers.Add(h.Key, h.Value);
        else
            foreach (var (k, v) in request.Headers ?? new Dictionary<string, string>())
                message.Headers.Add(k, Encoding.UTF8.GetBytes(v));

        var result = request.Partition is int p
            ? await producer.ProduceAsync(new TopicPartition(request.Topic, p), message, ct)
            : await producer.ProduceAsync(request.Topic, message, ct);

        producer.Flush(TimeSpan.FromSeconds(5));
        return new ProduceResult(result.Topic, result.Partition.Value, result.Offset.Value, result.Timestamp.UtcDateTime);
    }
}
