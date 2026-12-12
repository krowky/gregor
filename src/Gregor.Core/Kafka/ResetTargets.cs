namespace Gregor.Core.Kafka;

/// <summary>Where a reset moves a group's committed offset on one partition. Pure: no Kafka calls.</summary>
public static class ResetTargets
{
    /// <param name="low">The partition's low watermark (oldest offset still in the log).</param>
    /// <param name="high">The partition's high watermark (the offset the next message gets).</param>
    /// <param name="current">The group's committed offset, or -1 when it has none.</param>
    /// <param name="byTimestamp">For <see cref="ResetStrategy.ToTimestamp"/>: the first offset at or after the time, or a
    /// negative value when no message is that recent.</param>
    /// <returns>The new committed offset; -1 (only from <see cref="ResetStrategy.Explicit"/>) removes the commit.</returns>
    public static long NewOffset(ResetOffsetsRequest request, int partition, long low, long high, long current, long? byTimestamp)
        => request.Strategy switch
        {
            ResetStrategy.Earliest => low,
            ResetStrategy.Latest => high,
            ResetStrategy.ToOffset => Math.Clamp(request.Offset ?? low, low, high),
            ResetStrategy.ToTimestamp => byTimestamp is not >= 0 ? high : Math.Clamp(byTimestamp.Value, low, high),
            // Exact arithmetic: a huge shift goes to the end (or start), it must not wrap around.
            ResetStrategy.ShiftBy => (long)Int128.Clamp((Int128)(current < 0 ? low : current) + (request.Shift ?? 0), low, high),
            // Explicit is Undo: put back exactly what was there, even a commit below the log start (retention deleted
            // messages the group hadn't read yet). Clamping would change where the group's consumers resume.
            ResetStrategy.Explicit => request.Offsets![partition] < 0 ? -1 : request.Offsets[partition],
            _ => current,
        };
}
