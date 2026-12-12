using Confluent.SchemaRegistry;
using Gregor.Core.Decoding;
using NSubstitute;

namespace Gregor.Core.Tests;

public sealed class SchemaRegistryTests
{
    private const string StringSchema = """{"type":"string"}""";

    [Fact]
    public void A_browse_asks_the_registry_once_for_a_schema_it_cannot_load()
    {
        // Registry down or the id unknown: every message waiting for its own request (5 s each) would take hours on a big topic.
        var client = Substitute.For<ISchemaRegistryClient>();
        client.GetSchemaAsync(7, Arg.Any<string>()).Returns<Task<Schema>>(_ => throw new HttpRequestException("registry down"));
        var decoder = new PayloadDecoder(client);

        for (var i = 0; i < 100; i++)
        {
            var decoded = decoder.Decode(TestSupport.Frame(7, [2, 0x41]));
            Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);
            Assert.Contains("registry down", decoded.Text);
        }
        client.Received(1).GetSchemaAsync(7, Arg.Any<string>());

        // The next browse (a new decoder) asks again: the registry may be back.
        new PayloadDecoder(client).Decode(TestSupport.Frame(7, [2, 0x41]));
        client.Received(2).GetSchemaAsync(7, Arg.Any<string>());
    }

    [Fact]
    public void Producing_asks_the_registry_again_after_a_failed_lookup()
    {
        var client = Substitute.For<ISchemaRegistryClient>();
        client.GetSchemaAsync(1, Arg.Any<string>()).Returns(
            _ => throw new HttpRequestException("registry down"),
            _ => Task.FromResult(new Schema(StringSchema, SchemaType.Avro)));
        var decoder = new PayloadDecoder(client);

        Assert.Throws<HttpRequestException>(() => decoder.EncodeForSchema(1, "\"hi\""));
        Assert.Equal(TestSupport.Frame(1, [4, (byte)'h', (byte)'i']), decoder.EncodeForSchema(1, "\"hi\""));
    }

    [Fact]
    public void A_changed_registry_password_gets_its_own_client()
    {
        using var clients = new SchemaRegistryClients();
        var connection = new ClusterConnection
        {
            Name = "c", BootstrapServers = "b:9092",
            SchemaRegistryUrl = "http://registry:8081", SchemaRegistryUsername = "user", SchemaRegistryPassword = "old",
        };

        var first = clients.For(connection);
        Assert.Same(first, clients.For(connection with { }));
        Assert.NotSame(first, clients.For(connection with { SchemaRegistryPassword = "new" }));
        Assert.Null(clients.For(connection with { SchemaRegistryUrl = null }));
    }
}
