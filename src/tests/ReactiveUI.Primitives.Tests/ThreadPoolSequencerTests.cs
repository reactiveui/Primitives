// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Tests <see cref="ThreadPoolSequencer"/> driven by a <see cref="TimeProvider"/>.</summary>
public class ThreadPoolSequencerTests
{
    /// <summary>Timestamp ticks per second of a provider that counts milliseconds.</summary>
    private const long MillisecondFrequency = 1000;

    /// <summary>Name recorded by the work due after one second.</summary>
    private const string First = "first";

    /// <summary>Name recorded by the work due after two seconds.</summary>
    private const string Second = "second";

    /// <summary>A short delay used for scheduled work.</summary>
    private static readonly TimeSpan OneSecond = TimeSpan.FromSeconds(1);

    /// <summary>A delay later than <see cref="OneSecond"/>.</summary>
    private static readonly TimeSpan TwoSeconds = TimeSpan.FromSeconds(2);

    /// <summary>The smallest step of the virtual clock.</summary>
    private static readonly TimeSpan OneTick = TimeSpan.FromTicks(1);

    /// <summary>How long a test waits for work queued on the thread pool before failing.</summary>
    private static readonly TimeSpan HandOffTimeout = TimeSpan.FromSeconds(10);

    /// <summary>A value each caller sets before scheduling, read back inside the work.</summary>
    private static readonly AsyncLocal<string?> CallerValue = new();

    /// <summary>Immediate work runs with the <c>AsyncLocal</c> values of the caller that scheduled it.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ImmediateWorkRunsUnderTheCallersContext()
    {
        using ThreadPoolSequencer sequencer = new(TimeProvider.System);
        TaskCompletionSource<string?> seen = new(TaskCreationOptions.RunContinuationsAsynchronously);
        CallerValue.Value = First;

        using var scheduled = sequencer.Schedule(seen, static state => state.SetResult(CallerValue.Value));

        await Assert.That(await seen.Task.WaitAsync(HandOffTimeout)).IsEqualTo(First);
    }

    /// <summary>
    /// Each delayed item runs with the <c>AsyncLocal</c> values of the caller that scheduled it, not those of another
    /// caller or of the thread that fires the timer.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DelayedWorkRunsUnderTheContextOfTheCallerThatScheduledIt()
    {
        VirtualClock clock = new();
        var sequencer = InlineThreadPool.Create(clock);
        List<string?> seen = [];

        CallerValue.Value = First;
        using var first = sequencer.Schedule(seen, OneSecond, static state => state.Add(CallerValue.Value));
        CallerValue.Value = Second;
        using var second = sequencer.Schedule(seen, TwoSeconds, static state => state.Add(CallerValue.Value));
        CallerValue.Value = null;
        clock.AdvanceBy(TwoSeconds);

        await Assert.That(seen.SequenceEqual([First, Second])).IsTrue();
    }

    /// <summary>A sequencer built without context flow runs immediate and delayed work without the caller's values.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SequencerWithoutContextFlowRunsWorkWithoutTheCallersValues()
    {
        VirtualClock clock = new();
        using ThreadPoolSequencer sequencer = new(clock, flowExecutionContext: false);
        TaskCompletionSource<string?> immediate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<string?> delayed = [];

        CallerValue.Value = First;
        using var scheduledNow = sequencer.Schedule(immediate, static state => state.SetResult(CallerValue.Value));
        using var scheduledLater = sequencer.Schedule(delayed, OneSecond, static state => state.Add(CallerValue.Value));
        CallerValue.Value = null;
        clock.AdvanceBy(OneSecond);

        await Assert.That(await immediate.Task.WaitAsync(HandOffTimeout)).IsNull();
        await Assert.That(delayed.SequenceEqual([(string?)null])).IsTrue();
    }

    /// <summary>Delayed work scheduled while flow is suppressed does not carry the scheduling caller's values.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DelayedWorkScheduledWithFlowSuppressedDoesNotCarryTheCallersValues()
    {
        VirtualClock clock = new();
        var sequencer = InlineThreadPool.Create(clock);
        List<string?> seen = [];

        CallerValue.Value = First;
        using (ExecutionContext.SuppressFlow())
        {
            _ = sequencer.Schedule(seen, OneSecond, static state => state.Add(CallerValue.Value));
        }

        CallerValue.Value = null;
        clock.AdvanceBy(OneSecond);

        await Assert.That(seen.SequenceEqual([(string?)null])).IsTrue();
    }

    /// <summary>A sequencer rejects a missing provider.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConstructorRejectsANullProvider() =>
        await Assert.That(static () => new ThreadPoolSequencer((TimeProvider)null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>Sequencers built with the public provider constructor each read time from their own provider.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PublicConstructorReadsTheGivenProvider()
    {
        VirtualClock first = new(DateTimeOffset.UnixEpoch);
        VirtualClock second = new(DateTimeOffset.UnixEpoch + TwoSeconds);
        using ThreadPoolSequencer firstSequencer = new(first);
        using ThreadPoolSequencer secondSequencer = new(second);

        await Assert.That(firstSequencer.Now).IsEqualTo(DateTimeOffset.UnixEpoch);
        await Assert.That(secondSequencer.Now).IsEqualTo(DateTimeOffset.UnixEpoch + TwoSeconds);

        TaskCompletionSource<bool> ran = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using var scheduled = secondSequencer.Schedule(ran, static state => state.SetResult(Thread.CurrentThread.IsThreadPoolThread));
        await Assert.That(await ran.Task.WaitAsync(HandOffTimeout)).IsTrue();
    }

    /// <summary>The current time and timestamp follow the provider.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task NowAndTimestampFollowTheProvider()
    {
        VirtualClock clock = new(DateTimeOffset.UnixEpoch);
        var sequencer = InlineThreadPool.Create(clock);
        var start = sequencer.Timestamp;

        clock.AdvanceBy(TwoSeconds);

        await Assert.That(sequencer.Now).IsEqualTo(DateTimeOffset.UnixEpoch + TwoSeconds);
        await Assert.That(sequencer.Timestamp - start).IsEqualTo(Sequencer.ToTimestampDelta(TwoSeconds));
    }

    /// <summary>Work scheduled for a timestamp runs when the provider is advanced to it and not before.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ScheduledWorkRunsExactlyWhenTheProviderReachesItsTimestamp()
    {
        VirtualClock clock = new();
        var sequencer = InlineThreadPool.Create(clock);
        RecordingWorkItem item = new();

        sequencer.Schedule(item, sequencer.Timestamp + Sequencer.ToTimestampDelta(OneSecond));
        clock.AdvanceBy(OneSecond - OneTick);

        await Assert.That(item.ExecuteCount).IsEqualTo(0);

        clock.AdvanceBy(OneTick);

        await Assert.That(item.ExecuteCount).IsEqualTo(1);

        clock.AdvanceBy(TwoSeconds);

        await Assert.That(item.ExecuteCount).IsEqualTo(1);
    }

    /// <summary>Work due at several timestamps runs in due order as the provider advances.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ScheduledWorkRunsInDueOrder()
    {
        VirtualClock clock = new();
        var sequencer = InlineThreadPool.Create(clock);
        List<string> order = [];

        _ = sequencer.Schedule(order, TwoSeconds, static names => names.Add(Second));
        _ = sequencer.Schedule(order, OneSecond, static names => names.Add(First));
        clock.AdvanceBy(OneSecond);

        await Assert.That(order.SequenceEqual([First])).IsTrue();

        clock.AdvanceBy(OneSecond);

        await Assert.That(order.SequenceEqual([First, Second])).IsTrue();
    }

    /// <summary>Work scheduled by due work re-arms the delay timer.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WorkScheduledByDueWorkRunsWhenItsOwnTimestampIsReached()
    {
        VirtualClock clock = new();
        var sequencer = InlineThreadPool.Create(clock);
        RecordingWorkItem later = new();

        _ = sequencer.Schedule(
            (Owner: sequencer, Later: later),
            OneSecond,
            static state => state.Owner.Schedule(state.Later, state.Owner.Timestamp + Sequencer.ToTimestampDelta(OneSecond)));
        clock.AdvanceBy(OneSecond);

        await Assert.That(later.ExecuteCount).IsEqualTo(0);

        clock.AdvanceBy(OneSecond);

        await Assert.That(later.ExecuteCount).IsEqualTo(1);
    }

    /// <summary>Cancelled work never runs.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CancelledWorkDoesNotRun()
    {
        VirtualClock clock = new();
        var sequencer = InlineThreadPool.Create(clock);
        RecordingWorkItem cancelled = new();
        RecordingWorkItem kept = new();

        sequencer.Schedule(cancelled, sequencer.Timestamp + Sequencer.ToTimestampDelta(OneSecond));
        sequencer.Schedule(kept, sequencer.Timestamp + Sequencer.ToTimestampDelta(TwoSeconds));
        cancelled.Dispose();
        clock.AdvanceBy(TwoSeconds);

        await Assert.That(cancelled.ExecuteCount).IsEqualTo(0);
        await Assert.That(kept.ExecuteCount).IsEqualTo(1);
    }

    /// <summary>Immediate work runs through the immediate queue without touching the delay timer.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ImmediateWorkDoesNotCreateAnyTimer()
    {
        VirtualClock clock = new();
        ScaledTimeProvider provider = new(clock, TimeSpan.TicksPerSecond);
        var sequencer = InlineThreadPool.Create(provider);
        RecordingWorkItem now = new();
        RecordingWorkItem elapsed = new();

        sequencer.Schedule(now);
        sequencer.Schedule(elapsed, sequencer.Timestamp);

        await Assert.That(now.ExecuteCount).IsEqualTo(1);
        await Assert.That(elapsed.ExecuteCount).IsEqualTo(1);
        await Assert.That(provider.TimerDueTimes).IsEmpty();
    }

    /// <summary>All delayed work shares one timer created by the provider on first use.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DelayedWorkSharesOneProviderTimerCreatedOnFirstUse()
    {
        VirtualClock clock = new();
        ScaledTimeProvider provider = new(clock, TimeSpan.TicksPerSecond);
        var sequencer = InlineThreadPool.Create(provider);

        await Assert.That(provider.TimerDueTimes).IsEmpty();

        sequencer.Schedule(new RecordingWorkItem(), sequencer.Timestamp + Sequencer.ToTimestampDelta(OneSecond));
        sequencer.Schedule(new RecordingWorkItem(), sequencer.Timestamp + Sequencer.ToTimestampDelta(TwoSeconds));

        await Assert.That(provider.TimerDueTimes.Length).IsEqualTo(1);
    }

    /// <summary>A provider counting at a different frequency drives delayed work at the right wall time.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ProviderWithAnotherFrequencyDrivesDelayedWork()
    {
        VirtualClock clock = new();
        ScaledTimeProvider provider = new(clock, MillisecondFrequency);
        var sequencer = InlineThreadPool.Create(provider);
        RecordingWorkItem item = new();

        await Assert.That(provider.TimestampFrequency).IsNotEqualTo(Stopwatch.Frequency);

        sequencer.Schedule(item, sequencer.Timestamp + Sequencer.ToTimestampDelta(OneSecond));
        clock.AdvanceBy(OneSecond - TimeSpan.FromMilliseconds(1));

        await Assert.That(item.ExecuteCount).IsEqualTo(0);

        clock.AdvanceBy(TimeSpan.FromMilliseconds(1));

        await Assert.That(item.ExecuteCount).IsEqualTo(1);
        await Assert.That(sequencer.Timestamp).IsEqualTo(Sequencer.ToTimestampDelta(OneSecond));
    }

    /// <summary>Disposal cancels pending delayed work and stops the delay timer.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DisposeCancelsPendingWorkAndStopsTheTimer()
    {
        VirtualClock clock = new();
        var sequencer = InlineThreadPool.Create(clock);
        RecordingWorkItem pending = new();

        sequencer.Schedule(pending, sequencer.Timestamp + Sequencer.ToTimestampDelta(OneSecond));
        sequencer.Dispose();
        clock.AdvanceBy(TwoSeconds);

        await Assert.That(pending.IsDisposed).IsTrue();
        await Assert.That(pending.ExecuteCount).IsEqualTo(0);
    }
}
