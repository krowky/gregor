using Gregor.Core;
using Microsoft.AspNetCore.SignalR;

namespace Gregor.Api;

/// <summary>
/// Streams the same IAsyncEnumerable the desktop app consumes. SignalR cancels the token when the
/// client disposes the stream or disconnects, which stops the Kafka consume loop.
/// Client (TypeScript): <c>connection.stream("Browse", request).subscribe({ next, complete, error })</c>
/// </summary>
public sealed class MessagesHub(IMessageBrowser browser) : Hub
{
    public IAsyncEnumerable<KafkaMessage> Browse(BrowseRequest request, CancellationToken cancellationToken)
        => browser.BrowseAsync(request, cancellationToken);
}
