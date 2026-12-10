// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using Avalonia.Threading;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;

namespace ReactiveUI.Primitives.Avalonia.Tests;

/// <summary>Tests scheduler ordering and cancellation through controlled dispatch callbacks.</summary>
public sealed partial class AvaloniaSchedulerTests
{
    /// <summary>The scheduler exposes UTC time and the shared monotonic timestamp scale.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ClockProperties_UseSharedSequencerClock()
    {
        AvaloniaScheduler scheduler = new(Dispatcher.UIThread);
        var before = System.Diagnostics.Stopwatch.GetTimestamp();
        var timestamp = scheduler.Timestamp;
        var after = System.Diagnostics.Stopwatch.GetTimestamp();

        await Assert.That(scheduler.Now.Offset).IsEqualTo(TimeSpan.Zero);
        await Assert.That(timestamp).IsGreaterThanOrEqualTo(before);
        await Assert.That(timestamp).IsLessThanOrEqualTo(after);
    }

    /// <summary>Immediate and already-due items share an ordered batch that skips cancelled work.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ScheduleCoalescesOrderedWorkAndSkipsCancellation()
    {
        ManualDispatcher dispatcher = new();
        var scheduler = dispatcher.Create();
        List<int> values = [];
        CancellableWorkItem cancelled = new(() => values.Add(0));
        scheduler.Schedule(new CancellableWorkItem(() => values.Add(1)));
        scheduler.Schedule(cancelled);
        scheduler.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)), long.MinValue);
        cancelled.Dispose();
        await Assert.That(values).IsEmpty();
        await Assert.That(dispatcher.Drains).Count().IsEqualTo(1);
        await Assert.That(dispatcher.Delays).IsEmpty();
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1, SecondValue], EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Work scheduled during a callback waits for a later posted batch.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ReentrantScheduleRunsInTheNextBatch()
    {
        ManualDispatcher dispatcher = new();
        var scheduler = dispatcher.Create();
        List<int> values = [];
        scheduler.Schedule(new CancellableWorkItem(() =>
        {
            values.Add(1);
            scheduler.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)));
        }));
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1], EqualityComparer<int>.Default, CollectionOrdering.Matching);
        await Assert.That(dispatcher.Drains).Count().IsEqualTo(1);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1, SecondValue], EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>A rejected post retains work for a later accepted post.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task RejectedPostRetainsQueuedWork()
    {
        ManualDispatcher dispatcher = new() { AcceptsPosts = false };
        var scheduler = dispatcher.Create();
        List<int> values = [];
        scheduler.Schedule(new CancellableWorkItem(() => values.Add(1)));
        await Assert.That(dispatcher.Drains).IsEmpty();
        dispatcher.AcceptsPosts = true;
        scheduler.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)));
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1, SecondValue], EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Delayed work retains its due timestamp and observes cancellation before delivery.</summary>
    /// <param name="cancel">Whether cancellation happens before delivery.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedScheduleWaitsForItsCallback(bool cancel)
    {
        ManualDispatcher dispatcher = new();
        var scheduler = dispatcher.Create();
        var calls = 0;
        CancellableWorkItem item = new(() => calls++);
        scheduler.Schedule(item, long.MaxValue);
        await Assert.That(calls).IsEqualTo(0);
        await Assert.That(dispatcher.Drains).IsEmpty();
        var pending = dispatcher.Delays.Dequeue();
        await Assert.That(pending.Item).IsSameReferenceAs(item);
        await Assert.That(pending.Due).IsEqualTo(long.MaxValue);
        if (cancel)
        {
            item.Dispose();
        }

        DispatchSequencerState.RunIfActive(pending.Item);
        await Assert.That(calls).IsEqualTo(cancel ? 0 : 1);
    }

    /// <summary>Both scheduling overloads reject missing work.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ScheduleRejectsNullWorkItems()
    {
        var scheduler = new ManualDispatcher().Create();
        await Assert.That(() => scheduler.Schedule(null!)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(() => scheduler.Schedule(null!, long.MaxValue)).ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>Retains callbacks until the test delivers them.</summary>
    private sealed class ManualDispatcher
    {
        /// <summary>Gets the posted batches.</summary>
        public Queue<Action> Drains { get; } = new();

        /// <summary>Gets work awaiting its due timestamp.</summary>
        public Queue<(IWorkItem Item, long Due)> Delays { get; } = new();

        /// <summary>Gets or sets whether a post is accepted.</summary>
        public bool AcceptsPosts { get; set; } = true;

        /// <summary>Creates a scheduler controlled by these callbacks.</summary>
        /// <returns>The scheduler.</returns>
        public AvaloniaScheduler Create() =>
            new(Dispatcher.UIThread, DispatcherPriority.Normal, Post, (item, due) => Delays.Enqueue((item, due)));

        /// <summary>Retains an accepted callback without running it.</summary>
        /// <param name="drain">The callback to retain.</param>
        /// <returns>Whether the callback was accepted.</returns>
        private bool Post(Action drain)
        {
            if (!AcceptsPosts)
            {
                return false;
            }

            Drains.Enqueue(drain);
            return true;
        }
    }
}
