namespace Gregor.Core.Tests;

/// <summary>The arithmetic the screens show: a group's lag and progress, a reset preview, how a payload is displayed.</summary>
public class ModelTests
{
    [Theory]
    //          committed low high   has commit  lag  next  progress
    [InlineData(15, 10, 20, true, 5, 15, 0.5)]
    [InlineData(0, 0, 8, true, 8, 0, 0.0)]        // a commit at offset 0 is a commit
    [InlineData(-1, 10, 20, false, 10, 10, 0.0)]  // no commit: everything retained is lag (auto.offset.reset=earliest)
    [InlineData(5, 10, 20, true, 15, 10, 0.0)]    // retention deleted past the commit: Kafka still counts from the commit
    [InlineData(20, 10, 20, true, 0, 20, 1.0)]
    [InlineData(25, 10, 20, true, 0, 25, 1.0)]    // a commit past the end (the topic was truncated) counts as done
    [InlineData(-1, 7, 7, false, 0, 7, 1.0)]      // an empty partition has nothing to consume
    [InlineData(3, 7, 7, true, 4, 7, 1.0)]
    public void A_groups_lag_and_progress(long committed, long low, long high, bool hasCommit, long lag, long next, double progress)
    {
        var row = new ConsumerGroupLag("g", "t", 0, committed, low, high);
        Assert.Equal(hasCommit, row.HasCommit);
        Assert.Equal(lag, row.Lag);
        Assert.Equal(lag > 0, row.HasLag);
        Assert.Equal(next, row.NextOffset);
        Assert.Equal(progress, row.Progress, 1e-9);
    }

    [Theory]
    //          current new low high  lag before  lag after  changes
    [InlineData(15, 12, 10, 20, 5, 8, true)]   // back 3: reprocessed
    [InlineData(15, 18, 10, 20, 5, 2, true)]   // ahead 3: skipped
    [InlineData(15, 15, 10, 20, 5, 5, false)]
    [InlineData(-1, 10, 10, 20, 10, 10, true)] // first commit
    [InlineData(12, -1, 10, 20, 8, 10, true)]  // undo removes the commit
    [InlineData(25, 30, 10, 20, 0, 0, true)]   // past the end either way
    public void A_reset_preview_row(long current, long @new, long low, long high, long lagBefore, long lagAfter, bool changes)
    {
        var row = new ResetPreviewRow(0, current, @new, low, high);
        Assert.Equal(lagBefore, row.LagBefore);
        Assert.Equal(lagAfter, row.LagAfter);
        Assert.Equal(lagAfter - lagBefore, row.Delta);
        Assert.Equal(changes, row.Changes);
    }

    [Fact]
    public void A_reset_can_be_applied_when_any_partition_changes_and_nothing_blocks_it()
    {
        ResetPreviewRow same = new(0, 15, 15, 10, 20), back = new(1, 15, 12, 10, 20), ahead = new(2, 15, 19, 10, 20);
        ResetPreview Preview(string? blocker, params ResetPreviewRow[] rows) => new("g", "t", "Empty", 0, rows, blocker);

        Assert.True(Preview(null, same, back).CanApply);
        Assert.False(Preview(null, same).CanApply);
        Assert.False(Preview(null).CanApply);
        Assert.False(Preview("The group has 2 active members", same, back).CanApply);

        var both = Preview(null, same, back, ahead);
        Assert.Equal(3, both.Reprocessed);
        Assert.Equal(4, both.Skipped);
    }

    [Theory]
    [InlineData(PayloadFormat.Json, """{"a":1}""", true, "{\n  \"a\": 1\n}")]
    [InlineData(PayloadFormat.Avro, """[1,{"b":null}]""", true, "[\n  1,\n  {\n    \"b\": null\n  }\n]")]
    [InlineData(PayloadFormat.JsonSchema, """{"a":1}""", true, "{\n  \"a\": 1\n}")]
    [InlineData(PayloadFormat.Protobuf, """{"a":1}""", true, "{\n  \"a\": 1\n}")]
    [InlineData(PayloadFormat.Avro, "\"just a string\"", false, "\"just a string\"")] // a JSON value, but nothing to indent
    [InlineData(PayloadFormat.Text, """{"a":1}""", false, """{"a":1}""")]           // text that happens to look like JSON
    [InlineData(PayloadFormat.Binary, "[0x7B]", false, "[0x7B]")]
    [InlineData(PayloadFormat.Json, "", false, "")]
    [InlineData(PayloadFormat.Json, "{not json", true, "{not json")]                 // shown as it is rather than failing
    public void How_a_payload_is_displayed(PayloadFormat format, string text, bool isJson, string display)
    {
        var payload = new DecodedPayload(format, text);
        Assert.Equal(isJson, payload.IsJson);
        Assert.Equal(display.ReplaceLineEndings("\n"), payload.Display.ReplaceLineEndings("\n"));
    }

    [Fact]
    public void The_grid_preview_is_one_line_of_at_most_300_characters()
    {
        Assert.Equal("a b c", new DecodedPayload(PayloadFormat.Text, "a\nb\r\nc").Preview);
        var exactly = new string('x', 300);
        Assert.Equal(exactly, new DecodedPayload(PayloadFormat.Text, exactly).Preview);
        Assert.Equal(exactly + "…", new DecodedPayload(PayloadFormat.Text, exactly + "y").Preview);
        Assert.Equal(exactly + "…", new DecodedPayload(PayloadFormat.Text, new string('x', 1_000_000)).Preview);
    }
}
