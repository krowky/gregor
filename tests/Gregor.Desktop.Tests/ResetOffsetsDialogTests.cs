using System.Globalization;
using Gregor.Core;
using Gregor.Desktop.ViewModels;
using Microsoft.Extensions.Time.Testing;

namespace Gregor.Desktop.Tests;

/// <summary>
/// The reset-offsets dialog driven by random sequences of user actions, server answers (in any order, or failing),
/// other consumers committing or joining the group, and time passing. After every step the dialog's safeguards must
/// hold; at the end, once everything has settled, the preview must match what the user entered.
/// </summary>
public class ResetOffsetsDialogTests
{
    private const string Group = "billing-service";
    private const string Topic = "orders";
    private static readonly int[] PartitionIds = [0, 1, 2];

    // --- Steps: what can happen while the dialog is open ---

    public abstract record Step
    {
        internal abstract void Run(Scenario s);
    }

    public sealed record SetStrategy(ResetStrategy Strategy) : Step { internal override void Run(Scenario s) => s.Vm.Strategy = Strategy; }
    public sealed record TypeOffset(string Text) : Step { internal override void Run(Scenario s) => s.Vm.OffsetText = Text; }
    public sealed record TypeShift(string Text) : Step { internal override void Run(Scenario s) => s.Vm.ShiftText = Text; }
    public sealed record TypeTime(string Text) : Step { internal override void Run(Scenario s) => s.Vm.TimeText = Text; }
    public sealed record SelectPartition(int Index) : Step { internal override void Run(Scenario s) => s.Vm.SelectedPartitionIndex = Index; }
    public sealed record TypeConfirmation(string Text) : Step { internal override void Run(Scenario s) => s.Vm.ConfirmText = Text; }

    /// <summary>Clicks only when the button is enabled, as in the UI.</summary>
    public sealed record ClickApply : Step
    {
        internal override void Run(Scenario s) { if (s.Vm.ApplyCommand.CanExecute(null)) s.Vm.ApplyCommand.Execute(null); }
    }

    public sealed record ClickUndo : Step
    {
        internal override void Run(Scenario s)
        {
            if (!s.Vm.UndoCommand.CanExecute(null)) return;
            // Undoing a reset that failed part way is acting on why it failed: the reason may go from the screen.
            s.Cluster.ForgetApplyFailure();
            s.Vm.UndoCommand.Execute(null);
        }
    }

    public sealed record Wait(int Milliseconds) : Step { internal override void Run(Scenario s) => s.Time.Advance(TimeSpan.FromMilliseconds(Milliseconds)); }

    public sealed record AnswerPreview(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Cluster.PendingPreviews.Count > 0) s.Cluster.AnswerPreview(Index); }
    }

    public sealed record FailPreview(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Cluster.PendingPreviews.Count > 0) s.Cluster.FailPreview(Index); }
    }

    public sealed record AnswerApply(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Cluster.PendingApplies.Count > 0) s.Cluster.AnswerApply(Index); }
    }

    public sealed record FailApply(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Cluster.PendingApplies.Count > 0) s.Cluster.FailApply(Index); }
    }

    public sealed record PartlyApply(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Cluster.PendingApplies.Count > 0) s.Cluster.PartlyApply(Index); }
    }

    public sealed record OtherConsumerCommits(int Partition, long Offset) : Step
    {
        internal override void Run(Scenario s) => s.Cluster.Committed[Partition] = Offset;
    }

    public sealed record ConsumerJoins : Step { internal override void Run(Scenario s) => s.Cluster.Members++; }

    public sealed record ConsumerLeaves : Step
    {
        internal override void Run(Scenario s) => s.Cluster.Members = Math.Max(0, s.Cluster.Members - 1);
    }

    private static readonly Gen<int> AnyIndex = Gen.Int[0, 3];

    private static readonly Gen<Step> AnyStep = Gen.Frequency(
        (3, Gen.OneOf(ResetStrategy.Earliest, ResetStrategy.Latest, ResetStrategy.ToOffset, ResetStrategy.ToTimestamp, ResetStrategy.ShiftBy)
            .Select(x => (Step)new SetStrategy(x))),
        (3, Gen.OneOf("0", "5", "42", "100", "-3", "", "abc", "99999999999").Select(x => (Step)new TypeOffset(x))),
        (2, Gen.OneOf("-100", "-1", "0", "7", "1000", "x").Select(x => (Step)new TypeShift(x))),
        (1, Gen.OneOf("2026-12-12 10:00", "2026-01-01 00:00", "", "not a date").Select(x => (Step)new TypeTime(x))),
        (2, Gen.Int[0, PartitionIds.Length].Select(x => (Step)new SelectPartition(x))),
        (4, Gen.OneOf(Group, $" {Group} ", "Billing-Service", "billing", "").Select(x => (Step)new TypeConfirmation(x))),
        (4, Gen.Const((Step)new ClickApply())),
        (2, Gen.Const((Step)new ClickUndo())),
        (4, Gen.OneOf(0, 100, 349, 350, 1000).Select(x => (Step)new Wait(x))),
        (6, AnyIndex.Select(x => (Step)new AnswerPreview(x))),
        (1, AnyIndex.Select(x => (Step)new FailPreview(x))),
        (4, AnyIndex.Select(x => (Step)new AnswerApply(x))),
        (1, AnyIndex.Select(x => (Step)new FailApply(x))),
        (1, AnyIndex.Select(x => (Step)new PartlyApply(x))),
        (1, Gen.Select(Gen.Int[0, PartitionIds.Length - 1], Gen.Long[0, 120], (p, o) => (Step)new OtherConsumerCommits(p, o))),
        (1, Gen.Const((Step)new ConsumerJoins())),
        (1, Gen.Const((Step)new ConsumerLeaves())));

    // --- The scenario: dialog, cluster, clock and UI thread ---

    internal sealed class Scenario
    {
        public FakeCluster Cluster { get; } = new(new() { [0] = (0, 100), [1] = (10, 50), [2] = (0, 0) })
        {
            Committed = { [0] = 40, [1] = 50 },
        };
        public FakeTimeProvider Time { get; } = new(new DateTimeOffset(2026, 12, 12, 12, 0, 0, TimeSpan.Zero));
        public ResetOffsetsViewModel Vm { get; }
        public List<string> Violations { get; } = [];

        public Scenario()
        {
            Vm = new ResetOffsetsViewModel(Cluster, Time, new ClusterConnection { Name = "local", BootstrapServers = "localhost:9092" },
                Group, Topic, PartitionIds);

            // Why Apply failed has to stay on screen until the user changes the reset (or applies again).
            string[] inputs = [nameof(Vm.Strategy), nameof(Vm.OffsetText), nameof(Vm.TimeText), nameof(Vm.ShiftText), nameof(Vm.SelectedPartitionIndex)];
            Vm.PropertyChanged += (_, e) =>
            {
                if (inputs.Contains(e.PropertyName) && !Vm.IsApplying) Cluster.ForgetApplyFailure();
            };

            // Checked at the moment the dialog talks to the cluster (exceptions here would be swallowed as dialog errors).
            Cluster.OnPreview = request =>
            {
                if (Vm.IsDone && request.Strategy != ResetStrategy.Explicit)
                    Violations.Add("A new preview was requested after the reset was applied.");
            };
            Cluster.OnApply = (request, confirmed) =>
            {
                if (request.Strategy == ResetStrategy.Explicit)
                {
                    // Undo may only put back partitions that are still where the reset left them (or, after a partial
                    // reset, where they were before): anything else is a later commit that Undo would overwrite.
                    var last = Cluster.LastResult!;
                    var written = last.Applied.Rows.ToDictionary(r => r.Partition, r => r.New);
                    foreach (var row in confirmed.Rows.Where(r => r.Current != written[r.Partition] && r.Current != last.PreviousOffsets[r.Partition]))
                        Violations.Add($"Undo overwrites a commit made after the reset (partition {row.Partition} is at {row.Current}, the reset wrote {written[row.Partition]}).");
                    return;
                }
                if (!string.Equals(Vm.ConfirmText.Trim(), Group, StringComparison.Ordinal))
                    Violations.Add($"Applied without typing the group name (typed '{Vm.ConfirmText}').");
                if (!confirmed.CanApply)
                    Violations.Add($"Applied a preview that can't be applied (blocker: {confirmed.Blocker ?? "none"}).");
                if (!ReferenceEquals(confirmed, Vm.Preview) || !Vm.Rows.SequenceEqual(confirmed.Rows))
                    Violations.Add("Applied a preview other than the one on screen.");
                if (!Cluster.PreviewSource.TryGetValue(confirmed, out var shown) || !SameTarget(shown, CurrentInputs(Vm)))
                    Violations.Add("Applied a preview computed for different inputs than those on screen "
                                   + $"(preview for {Describe(shown)}, inputs now {Describe(CurrentInputs(Vm))}).");
            };
        }

        public void CheckInvariants(string after)
        {
            if (!Vm.Rows.SequenceEqual(Vm.Preview?.Rows ?? []))
                Violations.Add("The table doesn't show the current preview.");
            if (Vm.Preview?.Blocker is not null && Vm.ApplyCommand.CanExecute(null))
                Violations.Add("Apply is enabled while the group has active members.");
            if (CurrentInputs(Vm) is null && Vm.ApplyCommand.CanExecute(null))
                Violations.Add($"Apply is enabled while the input can't be read ({Vm.Strategy}: '{Vm.OffsetText}' / '{Vm.ShiftText}' / '{Vm.TimeText}').");
            if (Vm.IsApplying && Vm.CloseCommand.CanExecute(null))
                Violations.Add("The dialog can be closed while a reset or Undo is on its way.");
            if (Cluster.Applied is not null && !(Vm.IsDone && ReferenceEquals(Vm.Preview, Cluster.Applied)))
                Violations.Add("After a reset was written, the dialog doesn't show exactly what was applied.");
            if (Cluster.PartlyApplied && Cluster.Undos == 0 && !Vm.IsApplying && !(Vm.IsDone && Vm.CanUndo))
                Violations.Add("A reset that may have been partly applied can't be undone.");
            if (Cluster.Undos > 1)
                Violations.Add("Undo was applied more than once.");
            if (Cluster.ApplyFailure is { } reason && !Vm.IsApplying && Vm.Error is null)
                Violations.Add($"The reset failed ({reason}) but the dialog doesn't say why.");
            if (Violations.Count > 0)
                throw new Xunit.Sdk.XunitException($"After {after}:\n  " + string.Join("\n  ", Violations.Distinct()));
        }
    }

    /// <summary>The request the dialog's inputs stand for, or null when the input the strategy uses can't be read.</summary>
    private static ResetOffsetsRequest? CurrentInputs(ResetOffsetsViewModel vm)
    {
        long? Long(string text) => long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : null;
        DateTimeOffset? time = DateTimeOffset.TryParse(vm.TimeText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var t) ? t : null;
        var valid = vm.Strategy switch
        {
            ResetStrategy.ToOffset => Long(vm.OffsetText) is >= 0,
            ResetStrategy.ShiftBy => Long(vm.ShiftText) is not null,
            ResetStrategy.ToTimestamp => time is not null,
            _ => true,
        };
        return valid ? new()
        {
            ClusterId = Guid.Empty, GroupId = Group, Topic = Topic, Strategy = vm.Strategy,
            Offset = Long(vm.OffsetText), Timestamp = time, Shift = Long(vm.ShiftText),
            Partitions = vm.SelectedPartitionIndex > 0 ? [PartitionIds[vm.SelectedPartitionIndex - 1]] : null,
        } : null;
    }

    /// <summary>Whether two requests ask for the same reset (only the fields the strategy uses count).</summary>
    private static bool SameTarget(ResetOffsetsRequest? a, ResetOffsetsRequest? b)
        => a is not null && b is not null && a.Strategy == b.Strategy
        && (a.Partitions ?? PartitionIds).SequenceEqual(b.Partitions ?? PartitionIds)
        && a.Strategy switch
        {
            ResetStrategy.ToOffset => a.Offset == b.Offset,
            ResetStrategy.ShiftBy => a.Shift == b.Shift,
            ResetStrategy.ToTimestamp => a.Timestamp == b.Timestamp,
            _ => true,
        };

    private static string Describe(ResetOffsetsRequest? r) => r is null ? "unknown" :
        $"{r.Strategy}{r.Strategy switch { ResetStrategy.ToOffset => $" {r.Offset}", ResetStrategy.ShiftBy => $" {r.Shift}", ResetStrategy.ToTimestamp => $" {r.Timestamp:u}", _ => "" }}"
        + $" on {(r.Partitions is null ? "all partitions" : $"partition {string.Join(",", r.Partitions)}")}";

    private static void Run(Step[] steps) => UiLoop.Run(loop =>
    {
        var s = new Scenario();
        _ = s.Vm.InitializeAsync();
        loop.Drain();
        s.CheckInvariants("opening the dialog");

        foreach (var (step, i) in steps.Select((x, i) => (x, i)))
        {
            step.Run(s);
            loop.Drain();
            s.CheckInvariants($"step {i + 1}: {step}");
        }

        // Let everything settle: time passes and the cluster answers whatever is still pending, oldest first.
        for (var round = 0; round < 20; round++)
        {
            s.Time.Advance(TimeSpan.FromSeconds(1));
            loop.Drain();
            if (s.Cluster.PendingApplies.Count > 0) s.Cluster.AnswerApply(0);
            else if (s.Cluster.PendingPreviews.Count > 0) s.Cluster.AnswerPreview(0);
            else break;
            loop.Drain();
            s.CheckInvariants("settling");
        }

        if (!s.Vm.IsDone && CurrentInputs(s.Vm) is null && s.Vm.Error is null)
            s.Violations.Add("The input can't be read but the dialog doesn't say so.");
        if (!s.Vm.IsDone && s.Vm.Error is null)
        {
            if (s.Vm.IsLoading) s.Violations.Add("Still loading after everything settled.");
            if (s.Vm.Preview is null || !s.Cluster.PreviewSource.TryGetValue(s.Vm.Preview, out var shown) || !SameTarget(shown, CurrentInputs(s.Vm)))
                s.Violations.Add("After everything settled, the preview doesn't match the inputs on screen.");
        }
        s.CheckInvariants("everything settled");
    });

    // --- Regressions: shortest sequences for the bugs the property found ---

    [Fact]
    public void A_late_preview_does_not_replace_the_applied_table()
        => Run([new AnswerPreview(0), new TypeConfirmation(Group), new SetStrategy(ResetStrategy.Earliest), new ClickApply(),
            new AnswerApply(0), new AnswerPreview(0)]);

    [Fact]
    public void Apply_waits_for_the_preview_of_the_current_inputs()
        => Run([new AnswerPreview(0), new TypeConfirmation(Group), new SetStrategy(ResetStrategy.Earliest), new ClickApply()]);

    [Fact]
    public void Typing_just_before_apply_does_not_query_a_preview_after_the_reset()
        => Run([new AnswerPreview(0), new TypeConfirmation(Group), new SetStrategy(ResetStrategy.ShiftBy), new AnswerPreview(0),
            new TypeShift("7"), new ClickApply(), new AnswerApply(0), new Wait(350)]);

    [Fact]
    public void Changing_the_inputs_while_applying_keeps_the_applied_preview_on_screen()
        => Run([new AnswerPreview(0), new TypeConfirmation(Group), new ClickApply(), new SetStrategy(ResetStrategy.Earliest),
            new AnswerPreview(0), new AnswerApply(0)]);

    [Fact]
    public void A_refused_reset_keeps_saying_why()
        => Run([new AnswerPreview(0), new TypeConfirmation(Group), new OtherConsumerCommits(0, 75), new ClickApply(),
            new AnswerApply(0), new AnswerPreview(0)]);

    [Fact]
    public void Undo_does_not_overwrite_a_commit_made_after_the_reset()
        => Run([new AnswerPreview(0), new TypeConfirmation(Group), new SetStrategy(ResetStrategy.Earliest), new AnswerPreview(0),
            new ClickApply(), new AnswerApply(0), new OtherConsumerCommits(0, 75), new ClickUndo(), new AnswerPreview(0)]);

    [Fact]
    public void An_offset_that_cannot_be_read_is_not_taken_as_zero()
        => Run([new SetStrategy(ResetStrategy.ToOffset), new TypeOffset("abc"), new Wait(350), new AnswerPreview(0), new AnswerPreview(0),
            new TypeConfirmation(Group)]);

    [Fact]
    public void Safeguards_hold_for_any_sequence_of_actions_answers_and_timing()
        => AnyStep.Array[1, 40].Sample(Run, iter: 3_000, print: steps => "\n" + string.Join("\n", steps.Select((x, i) => $"{i + 1}. {x}")));
}
