using Gregor.Core.Decoding;
using Gregor.Core.Filtering;
using Gregor.Core.Kafka;
using Gregor.Core.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Gregor.Core;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the Kafka core. Hosts may register their own <see cref="IClusterConnectionStore"/> first
    /// (e.g. per-user store on the web); otherwise the JSON file store is used.
    /// </summary>
    public static IServiceCollection AddGregorCore(this IServiceCollection services)
    {
        // The clock is a dependency like any other: inject TimeProvider instead of reading DateTime.UtcNow or calling
        // Task.Delay directly, so time-dependent behaviour (debounces, "now" defaults) can be tested with a fake clock.
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<ISecretProtector>(_ => SecretProtector.ForCurrentPlatform());
        services.TryAddSingleton<IClusterConnectionStore>(sp => new JsonFileConnectionStore(
            sp.GetRequiredService<ISecretProtector>(), sp.GetRequiredService<TimeProvider>(), Path.Combine(GregorPaths.ConfigDir, "connections.json")));
        services.TryAddSingleton<IKafkaClientFactory, KafkaClientFactory>();
        services.TryAddSingleton<ISchemaRegistryClients, SchemaRegistryClients>();
        services.TryAddSingleton<IPayloadDecoderFactory, PayloadDecoderFactory>();
        services.TryAddSingleton<IMessageFilterFactory, JsMessageFilterFactory>();
        services.TryAddSingleton<IClusterService, ClusterService>();
        services.TryAddSingleton<IMessageBrowser, MessageBrowser>();
        services.TryAddSingleton<IMessageProducer, MessageProducer>();
        return services;
    }
}
