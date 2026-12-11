using System.Text.Json.Serialization;
using Gregor.Api;
using Gregor.Core;

var builder = WebApplication.CreateBuilder(args);

// For a multi-user deployment, register a per-user IClusterConnectionStore *before* AddGregorCore().
builder.Services.AddGregorCore();
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddSignalR().AddJsonProtocol(o => o.PayloadSerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p
    .WithOrigins("http://localhost:4200", "http://localhost:5173") // Angular / Vite dev servers
    .AllowAnyHeader().AllowAnyMethod().AllowCredentials()));

// TODO before exposing beyond localhost: authentication + authorization per cluster.

var app = builder.Build();
app.UseCors();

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
