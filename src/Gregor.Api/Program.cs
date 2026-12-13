using System.Text.Json.Serialization;
using Gregor.Api;
using Gregor.Core;
using Microsoft.AspNetCore.HostFiltering;

var builder = WebApplication.CreateBuilder(args);

// No authentication yet, so this API must only ever be reachable from this computer. Enforced here rather than left to
// configuration: ASPNETCORE_URLS or --urls can't widen it.
// - Listen on the loopback interface only (the port can still be set with Gregor:Port).
// - Accept only localhost host names. Otherwise a web page can use DNS rebinding (its own domain re-pointed to
//   127.0.0.1) to call this API as if it were same-origin, which CORS doesn't stop.
// - Browsers don't apply CORS to WebSockets, so the hub checks the Origin itself (see below).
builder.WebHost.ConfigureKestrel(o => o.ListenLocalhost(builder.Configuration.GetValue("Gregor:Port", 5000)));
builder.Services.Configure<HostFilteringOptions>(o =>
{
    o.AllowedHosts = LocalOnly.Hosts;
    o.AllowEmptyHosts = false;
});

// For a multi-user deployment, register a per-user IClusterConnectionStore *before* AddGregorCore().
builder.Services.AddGregorCore();
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddSignalR().AddJsonProtocol(o => o.PayloadSerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p
    .WithOrigins(LocalOnly.Origins)
    .AllowAnyHeader().AllowAnyMethod().AllowCredentials()));

// TODO before exposing beyond localhost: authentication + authorization per cluster.

var app = builder.Build();
app.UseCors();
app.Use(LocalOnly.RefuseForeignOriginsOnHubs);

// Map Core exceptions to HTTP status codes (ProblemDetails-style body).
app.Use(async (ctx, next) =>
{
    try { await next(); }
    catch (Exception ex) when (ex is KeyNotFoundException or Gregor.Core.Filtering.FilterSyntaxException or Confluent.Kafka.KafkaException)
    {
        ctx.Response.StatusCode = ex switch
        {
            KeyNotFoundException => StatusCodes.Status404NotFound,
            Gregor.Core.Filtering.FilterSyntaxException => StatusCodes.Status400BadRequest,
            _ => StatusCodes.Status502BadGateway, // broker unreachable / Kafka-side error
        };
        await ctx.Response.WriteAsJsonAsync(new { title = ex.Message, status = ctx.Response.StatusCode });
    }
});

var api = app.MapGroup("/api");

// Connections — never return secrets to the browser.
api.MapGet("/clusters", async (IClusterConnectionStore store, CancellationToken ct) =>
    (await store.GetAllAsync(ct)).Select(c => new { c.Id, c.Name, c.BootstrapServers, c.SecurityProtocol }));

api.MapGet("/clusters/{id:guid}/topics", (Guid id, bool? includeInternal, IClusterService svc, CancellationToken ct) =>
    svc.GetTopicsAsync(id, includeInternal ?? false, ct));

api.MapGet("/clusters/{id:guid}/topics/{topic}/partitions", (Guid id, string topic, IClusterService svc, CancellationToken ct) =>
    svc.GetPartitionsAsync(id, topic, ct));

api.MapGet("/clusters/{id:guid}/consumer-groups", (Guid id, IClusterService svc, CancellationToken ct) =>
    svc.GetConsumerGroupsAsync(id, ct));

api.MapGet("/clusters/{id:guid}/consumer-groups/{groupId}/lag", (Guid id, string groupId, IClusterService svc, CancellationToken ct) =>
    svc.GetConsumerGroupLagAsync(id, groupId, ct));

api.MapPost("/clusters/{id:guid}/produce", (Guid id, ProduceRequest req, IMessageProducer producer, CancellationToken ct) =>
    producer.ProduceAsync(req with { ClusterId = id }, ct));

// Message browsing streams over SignalR: connection.stream("Browse", request)
app.MapHub<MessagesHub>("/hubs/messages");

app.Run();

public partial class Program; // for WebApplicationFactory in Gregor.Api.Tests
