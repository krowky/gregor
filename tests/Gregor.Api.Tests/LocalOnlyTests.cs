using System.Net;
using Gregor.Core;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;

namespace Gregor.Api.Tests;

/// <summary>
/// The API has no authentication yet, so it must only answer this computer: requests addressed to another host name
/// (DNS rebinding) and hub connections from other web pages are refused, and saved secrets never leave it.
/// </summary>
public class LocalOnlyTests : IClassFixture<LocalOnlyTests.Api>
{
    private const string Secret = "sentinel-secret-9f2c";

    public sealed class Api : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(Microsoft.AspNetCore.Hosting.IWebHostBuilder builder)
            => builder.ConfigureTestServices(s => s.AddSingleton<IClusterConnectionStore>(new Store()));
    }

    private sealed class Store : IClusterConnectionStore
    {
        private static readonly ClusterConnection Saved = new()
        {
            Name = "prod", BootstrapServers = "kafka:9093", SecurityProtocol = SecurityProtocolKind.SaslSsl,
            SaslMechanism = SaslMechanismKind.ScramSha512, SaslUsername = "sentinel-user-41", SaslPassword = Secret,
            SchemaRegistryPassword = Secret,
        };

        public Task<IReadOnlyList<ClusterConnection>> GetAllAsync(CancellationToken ct = default) => Task.FromResult<IReadOnlyList<ClusterConnection>>([Saved]);
        public Task<ClusterConnection?> GetAsync(Guid id, CancellationToken ct = default) => Task.FromResult(id == Saved.Id ? Saved : null);
        public Task SaveAsync(ClusterConnection connection, CancellationToken ct = default) => throw new NotSupportedException();
        public Task DeleteAsync(Guid id, CancellationToken ct = default) => throw new NotSupportedException();
    }

    private readonly Api _api;
    public LocalOnlyTests(Api api) => _api = api;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("localhost")]
    [InlineData("localhost:5000")]
    [InlineData("127.0.0.1:5000")]
    [InlineData("[::1]:5000")]
    public async Task Requests_addressed_to_this_computer_are_answered(string host)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, "/api/clusters") { Headers = { Host = host } };
        var response = await _api.CreateClient().SendAsync(request, Ct);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Theory]
    [InlineData("attacker.example")]
    [InlineData("attacker.example:5000")]
    [InlineData("127.0.0.1.nip.io")]
    public async Task Requests_addressed_to_another_host_name_are_refused(string host)
    {
        // DNS rebinding: a web page's own domain, re-pointed to 127.0.0.1, so the browser treats the API as same-origin.
        using var request = new HttpRequestMessage(HttpMethod.Get, "/api/clusters") { Headers = { Host = host } };
        var response = await _api.CreateClient().SendAsync(request, Ct);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.DoesNotContain("kafka:9093", await response.Content.ReadAsStringAsync(Ct));
    }

    [Fact]
    public async Task Saved_passwords_are_never_returned()
    {
        var body = await _api.CreateClient().GetStringAsync("/api/clusters", Ct);
        Assert.Contains("kafka:9093", body);
        Assert.DoesNotContain(Secret, body);
        Assert.DoesNotContain("sentinel-user-41", body);
    }

    [Theory]
    [InlineData("https://attacker.example")]
    [InlineData("null")] // sandboxed iframes and file:// pages
    [InlineData("http://localhost:8080")] // another local web app
    public async Task Hub_websockets_from_other_web_pages_are_refused(string origin)
    {
        var client = _api.Server.CreateWebSocketClient();
        client.ConfigureRequest = r => r.Headers.Origin = origin;
        var refused = await Assert.ThrowsAnyAsync<Exception>(() => client.ConnectAsync(new Uri("ws://localhost/hubs/messages"), Ct));
        Assert.Contains("403", refused.Message);
    }

    [Theory]
    [InlineData("http://localhost:5173")]
    [InlineData(null)] // not a browser
    public async Task Hub_websockets_from_the_web_ui_or_non_browsers_connect(string? origin)
    {
        var client = _api.Server.CreateWebSocketClient();
        if (origin is not null) client.ConfigureRequest = r => r.Headers.Origin = origin;
        using var socket = await client.ConnectAsync(new Uri("ws://localhost/hubs/messages"), Ct);
        Assert.Equal(System.Net.WebSockets.WebSocketState.Open, socket.State);
    }

    [Fact]
    public async Task Hub_negotiation_from_other_web_pages_is_refused()
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/hubs/messages/negotiate?negotiateVersion=1")
        {
            Headers = { { "Origin", "https://attacker.example" } },
        };
        var response = await _api.CreateClient().SendAsync(request, Ct);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
    }
}
