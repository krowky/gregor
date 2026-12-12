using Gregor.Core.Kafka;

namespace Gregor.Core.Tests;

/// <summary>Where a reset moves a group's offsets: must stay inside the log, mean what the strategy says, and be undoable.</summary>
public class ResetTargetsTests
{
    private sealed record Case(long Low, long High, long Current, ResetStrategy Strategy, long Offset, long Shift, long ByTimestamp)
    {
        public ResetOffsetsRequest Request => new()
        {
            ClusterId = Guid.Empty, GroupId = "g", Topic = "t", Strategy = Strategy,
            Offset = Offset, Shift = Shift, Timestamp = DateTimeOffset.UnixEpoch,
        };
        public long NewOffset => ResetTargets.NewOffset(Request, 0, Low, High, Current, ByTimestamp);
    }

    /// <summary>Any long, with the edges and small values (the interesting ones) much more likely.</summary>
    private static readonly Gen<long> AnyLong = Gen.Frequency(
        (4, Gen.Long[-1_000, 1_000]),
        (2, Gen.Long),
        (1, Gen.OneOf(long.MinValue, long.MinValue + 1, long.MaxValue - 1, long.MaxValue, 0L, -1L)));

    private static readonly Gen<Case> AnyCase =
        from low in Gen.Frequency((3, Gen.Long[0, 100]), (1, Gen.Long[0, 1L << 50]))
        from size in Gen.Frequency((3, Gen.Long[0, 100]), (1, Gen.Long[0, 1L << 50]))
        // A group's commit can be anywhere: none (-1), below the log start (retention deleted what it hadn't read
        // yet), inside, or at the end.
        from current in Gen.Frequency((1, Gen.Const(-1L)), (1, Gen.Long[0, low]), (3, Gen.Long[low, low + size]))
        from strategy in Gen.OneOf(ResetStrategy.Earliest, ResetStrategy.Latest, ResetStrategy.ToOffset, ResetStrategy.ToTimestamp, ResetStrategy.ShiftBy)
        from offset in AnyLong
        from shift in AnyLong
        from byTs in Gen.Frequency((1, Gen.Const(-1L)), (3, Gen.Long[low, low + size]))
        select new Case(low, low + size, current, strategy, offset, shift, byTs);

    [Fact]
    public void A_reset_never_leaves_the_log()
        => AnyCase.Sample(c => c.NewOffset >= c.Low && c.NewOffset <= c.High, iter: 100_000);

    [Fact]
    public void A_reset_goes_where_the_strategy_says()
        => AnyCase.Sample(c =>
        {
            Int128 Clamp(Int128 x) => x < c.Low ? c.Low : x > c.High ? c.High : x;
            Int128 expected = c.Strategy switch
            {
                ResetStrategy.Earliest => c.Low,
                ResetStrategy.Latest => c.High,
                ResetStrategy.ToOffset => Clamp(c.Offset),
                ResetStrategy.ToTimestamp => c.ByTimestamp < 0 ? c.High : Clamp(c.ByTimestamp),
                // Exact arithmetic: shifting by a huge amount goes to the end, never wraps around to the start.
                ResetStrategy.ShiftBy => Clamp((Int128)(c.Current < 0 ? c.Low : c.Current) + c.Shift),
                _ => throw new InvalidOperationException(),
            };
            return c.NewOffset == expected;
        }, iter: 100_000);

    [Fact]
    public void Undo_puts_back_exactly_the_previous_offset()
        => AnyCase.Sample(c =>
        {
            // The log may have moved on in between (retention, new messages).
            var undo = new ResetOffsetsRequest
            {
                ClusterId = Guid.Empty, GroupId = "g", Topic = "t", Strategy = ResetStrategy.Explicit,
                Offsets = new Dictionary<int, long> { [0] = c.Current },
            };
            return ResetTargets.NewOffset(undo, 0, c.Low, c.High + 5, c.NewOffset, null) == c.Current;
        }, iter: 100_000);

    [Theory]
    [InlineData(-1)]
    [InlineData(-2)]
    [InlineData(long.MinValue)]
    public void An_explicit_negative_offset_removes_the_commit(long offset)
    {
        var undo = new ResetOffsetsRequest
        {
            ClusterId = Guid.Empty, GroupId = "g", Topic = "t", Strategy = ResetStrategy.Explicit,
            Offsets = new Dictionary<int, long> { [0] = offset },
        };
        Assert.Equal(-1, ResetTargets.NewOffset(undo, 0, 5, 10, 7, null));
    }
}
