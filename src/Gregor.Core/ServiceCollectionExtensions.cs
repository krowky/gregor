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
        services.TryAddSingleton<ISecretProtector>(_ => SecretProtector.ForCurrentPlatform());
        services.TryAddSingleton<IClusterConnectionStore>(sp => new JsonFileConnectionStore(sp.GetRequiredService<ISecretProtector>()));
        services.TryAddSingleton<KafkaClientFactory>();
        services.TryAddSingleton<PayloadDecoderFactory>();
        services.TryAddSingleton<IPayloadDecoderFactory>(sp => sp.GetRequiredService<PayloadDecoderFactory>());
        services.TryAddSingleton<IMessageFilterFactory, JsMessageFilterFactory>();
        services.TryAddSingleton<IClusterService, ClusterService>();
        services.TryAddSingleton<IMessageBrowser, MessageBrowser>();
        services.TryAddSingleton<IMessageProducer, MessageProducer>();
        return services;
    }
}
