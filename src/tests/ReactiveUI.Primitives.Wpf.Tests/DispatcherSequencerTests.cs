// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Windows.Threading;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;

namespace ReactiveUI.Primitives.Wpf.Tests;

/// <summary>Tests dispatcher batching and cancellation with manually invoked callbacks.</summary>
public sealed partial class DispatcherSequencerTests
{
    /// <summary>Construction retains dispatcher identity, priority, and UTC clock semantics.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ConstructorRetainsDispatcherAndPriority()
    {
        var dispatcher = Dispatcher.CurrentDispatcher;
        DispatcherSequencer sequencer = new(dispatcher, DispatcherPriority.Background);
        await Assert.That(sequencer.Dispatcher).IsSameReferenceAs(dispatcher);
        await Assert.That(sequencer.Priority).IsEqualTo(DispatcherPriority.Background);
        await Assert.That(new DispatcherSequencer(dispatcher).Priority).IsEqualTo(DispatcherPriority.Normal);
        await Assert.That(sequencer.Now.Offset).IsEqualTo(TimeSpan.Zero);
        await Assert.That(sequencer.ToString()).IsEqualTo(typeof(DispatcherSequencer).FullName);
    }

    /// <summary>The dispatcher sequencer shares the monotonic timestamp scale used by scheduled work.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Timestamp_UsesSharedSequencerClock()
    {
        DispatcherSequencer sequencer = new(Dispatcher.CurrentDispatcher);
        var before = System.Diagnostics.Stopwatch.GetTimestamp();
        var timestamp = sequencer.Timestamp;
        var after = System.Diagnostics.Stopwatch.GetTimestamp();

        await Assert.That(timestamp).IsGreaterThanOrEqualTo(before);
        await Assert.That(timestamp).IsLessThanOrEqualTo(after);
    }

    /// <summary>A posted batch preserves order and skips cancelled work.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ScheduleCoalescesOrderedWorkAndSkipsCancellation()
    {
        Queue<Action> drains = new();
        DispatcherSequencer sequencer = new(
            Dispatcher.CurrentDispatcher,
            DispatcherPriority.Normal,
            drain =>
            {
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
        await Assert.That(values).IsEmpty();
        await Assert.That(drains).Count().IsEqualTo(1);
        drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1, SecondValue], EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Reentrant scheduling is delivered by a later batch.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ScheduleDuringDrainWaitsForTheNextDrain()
    {
        Queue<Action> drains = new();
        DispatcherSequencer sequencer = new(
            Dispatcher.CurrentDispatcher,
            DispatcherPriority.Normal,
            drain =>
            {
                drains.Enqueue(drain);
                return true;
            },
            null);
        List<int> values = [];
        sequencer.Schedule(new CancellableWorkItem(() =>
        {
            values.Add(1);
            sequencer.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)));
        }));
        drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1], EqualityComparer<int>.Default, CollectionOrdering.Matching);
        drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1, SecondValue], EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Delayed callbacks preserve cancellation before their explicit delivery.</summary>
    /// <param name="cancel">Whether to cancel before delivery.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedScheduleWaitsForItsCallback(bool cancel)
    {
        Queue<(IWorkItem Item, long Due)> delayed = new();
        DispatcherSequencer sequencer = new(
            Dispatcher.CurrentDispatcher,
            DispatcherPriority.Normal,
            static _ => throw new InvalidOperationException("Unexpected immediate dispatch."),
            (item, due) => delayed.Enqueue((item, due)));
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
