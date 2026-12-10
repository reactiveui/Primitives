// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;

namespace ReactiveUI.Primitives.WinForms.Tests;

/// <summary>Tests control dispatch with manually delivered callbacks and handle notifications.</summary>
public sealed partial class ControlSequencerTests
{
    /// <summary>The public constructor retains the control and exposes its clock without creating a handle.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Constructor_RetainsControlWithoutCreatingHandle()
    {
        using var control = CreateControl();
        ControlSequencer sequencer = new(control);
        var before = System.Diagnostics.Stopwatch.GetTimestamp();
        var timestamp = sequencer.Timestamp;
        var after = System.Diagnostics.Stopwatch.GetTimestamp();

        await Assert.That(sequencer.Control).IsSameReferenceAs(control);
        await Assert.That(control.IsHandleCreated).IsFalse();
        await Assert.That(sequencer.Now.Offset).IsEqualTo(TimeSpan.Zero);
        await Assert.That(timestamp).IsGreaterThanOrEqualTo(before);
        await Assert.That(timestamp).IsLessThanOrEqualTo(after);
    }

    /// <summary>Work rejected before handle creation is retried in order when the handle becomes ready.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task HandleCreatedRetriesQueuedWorkAndSkipsCancellation()
    {
        using var control = CreateControl();
        Queue<Action> drains = new();
        var ready = false;
        ControlSequencer sequencer = new(
            control,
            drain =>
            {
                if (!ready)
                {
                    return false;
                }

                drains.Enqueue(drain);
                return true;
            },
            null);
        List<int> values = [];
        CancellableWorkItem cancelled = new(() => values.Add(0));
        sequencer.Schedule(new CancellableWorkItem(() => values.Add(1)));
        sequencer.Schedule(cancelled);
        sequencer.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)), 0);
        cancelled.Dispose();
        await Assert.That(sequencer.Control).IsSameReferenceAs(control);
        await Assert.That(drains).IsEmpty();
        await Assert.That(values).IsEmpty();
        ready = true;
        sequencer.OnHandleCreated(control, EventArgs.Empty);
        await Assert.That(drains).Count().IsEqualTo(1);
        drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1, SecondValue], EqualityComparer<int>.Default, CollectionOrdering.Matching);
        sequencer.OnHandleCreated(control, EventArgs.Empty);
        await Assert.That(drains).IsEmpty();
    }

    /// <summary>Delayed work waits for its callback and skips cancellation.</summary>
    /// <param name="cancel">Whether to cancel before delivery.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedScheduleWaitsForItsCallback(bool cancel)
    {
        using var control = CreateControl();
        Queue<(IWorkItem Item, long Due)> delayed = new();
        ControlSequencer sequencer = new(control, static _ => false, (item, due) => delayed.Enqueue((item, due)));
        var calls = 0;
        CancellableWorkItem item = new(() => calls++);
        sequencer.Schedule(item, long.MaxValue);
        await Assert.That(calls).IsEqualTo(0);
        var pending = delayed.Dequeue();
        await Assert.That(pending.Due).IsEqualTo(long.MaxValue);
        if (cancel)
        {
            item.Dispose();
        }

        DispatchSequencerState.RunIfActive(pending.Item);
        await Assert.That(calls).IsEqualTo(cancel ? 0 : 1);
    }
}
