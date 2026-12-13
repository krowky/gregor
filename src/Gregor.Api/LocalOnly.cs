namespace Gregor.Api;

/// <summary>What keeps this unauthenticated API to the computer it runs on (see Program.cs).</summary>
public static class LocalOnly
{
    /// <summary>Host names a request may be addressed to: anything else is refused with 400.</summary>
    public static readonly string[] Hosts = ["localhost", "127.0.0.1", "[::1]"];

    /// <summary>Web pages allowed to call the API: the Angular and Vite dev servers.</summary>
    public static readonly string[] Origins = ["http://localhost:4200", "http://localhost:5173"];

    /// <summary>
    /// Refuses a hub request (WebSocket included) sent by a web page that isn't one of <see cref="Origins"/>. Browsers
    /// always send Origin with a WebSocket, and CORS doesn't cover WebSockets, so without this any page open in the
    /// browser could stream messages. Clients that aren't browsers send no Origin and are let through.
    /// </summary>
    public static async Task RefuseForeignOriginsOnHubs(HttpContext context, Func<Task> next)
    {
        if (context.Request.Path.StartsWithSegments("/hubs")
            && context.Request.Headers.Origin is { Count: > 0 } origin
            && !Origins.Contains(origin.ToString(), StringComparer.OrdinalIgnoreCase))
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }
        await next();
    }
}
