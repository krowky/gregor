using System.Collections.Concurrent;

namespace Gregor.Desktop.Tests;

/// <summary>
/// A single-threaded stand-in for the UI thread. Like Avalonia's dispatcher, every <c>await</c> continuation in a
/// ViewModel is queued back to this loop, and nothing runs until the test drains it. Together with a fake clock, that
/// makes a scenario fully deterministic: the test decides when time passes and when queued work runs.
/// </summary>
internal sealed class UiLoop : SynchronizationContext
{
    private readonly BlockingCollection<(SendOrPostCallback Callback, object? State)> _queue = new();

    public override void Post(SendOrPostCallback d, object? state) => _queue.Add((d, state));
    public override void Send(SendOrPostCallback d, object? state) => throw new NotSupportedException();
    public override SynchronizationContext CreateCopy() => this;

    /// <summary>Runs queued work, including anything it queues, until nothing is left.</summary>
    public void Drain()
    {
        while (_queue.TryTake(out var work)) work.Callback(work.State);
    }

    /// <summary>Runs <paramref name="body"/> with this loop as the current synchronization context.</summary>
    public static void Run(Action<UiLoop> body)
    {
        var loop = new UiLoop();
        var previous = Current;
        SetSynchronizationContext(loop);
        try { body(loop); }
        finally { SetSynchronizationContext(previous); }
    }
}
