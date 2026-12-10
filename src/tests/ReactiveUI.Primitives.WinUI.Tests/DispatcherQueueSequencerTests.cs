// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using Microsoft.UI.Dispatching;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;

namespace ReactiveUI.Primitives.WinUI.Tests;

/// <summary>Tests dispatcher queue batching, rejection, and cancellation through controlled callbacks.</summary>
public sealed partial class DispatcherQueueSequencerTests
{
    /// <summary>The number of milliseconds in a second, used to schedule work one millisecond ahead.</summary>
    private const long MillisecondsPerSecond = 1000;

    /// <summary>Public constructors retain a live queue and the selected priority.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Constructors_RetainDispatcherQueueAndPriority()
    {
        var controller = DispatcherQueueController.CreateOnDedicatedThread();
        try
        {
            var queue = controller.DispatcherQueue;
            DispatcherQueueSequencer defaults = new(queue);
            DispatcherQueueSequencer selected = new(queue, DispatcherQueuePriority.High);
            var adapted = queue.ToSequencer();
            var before = System.Diagnostics.Stopwatch.GetTimestamp();
            var timestamp = selected.Timestamp;
            var after = System.Diagnostics.Stopwatch.GetTimestamp();

            await Assert.That(defaults.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(defaults.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
            await Assert.That(selected.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(selected.Priority).IsEqualTo(DispatcherQueuePriority.High);
            await Assert.That(adapted.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(adapted.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
            await Assert.That(timestamp).IsGreaterThanOrEqualTo(before);
            await Assert.That(timestamp).IsLessThanOrEqualTo(after);
        }
        finally
        {
            await controller.ShutdownQueueAsync();
        }
    }

    /// <summary>Queued work preserves order and cancellation until the drain runs.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ScheduleCoalescesOrderedWorkAndSkipsCancellation()
    {
        ManualDispatcher dispatcher = new();
        var sequencer = dispatcher.Create();
        List<int> values = [];
        CancellableWorkItem cancelled = new(() => values.Add(0));
        sequencer.Schedule(new CancellableWorkItem(() => values.Add(1)));
        sequencer.Schedule(cancelled);
        sequencer.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)), 0);
        cancelled.Dispose();
        await Assert.That(values).IsEmpty();
        await Assert.That(dispatcher.Drains).Count().IsEqualTo(1);
        await Assert.That(dispatcher.LastPriority).IsEqualTo(DispatcherQueuePriority.High);
        await Assert.That(sequencer.Priority).IsEqualTo(DispatcherQueuePriority.High);
        await Assert.That(sequencer.Now.Offset).IsEqualTo(TimeSpan.Zero);
        await Assert.That(sequencer.ToString()).IsEqualTo(typeof(DispatcherQueueSequencer).FullName);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>A rejected post retains queued work and reuses its cached callback on retry.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task RejectedPostCanRetryWithoutLosingQueuedWork()
    {
        ManualDispatcher dispatcher = new() { AcceptsPosts = false };
        var sequencer = dispatcher.Create();
        List<int> values = [];
        await Assert.That(() => sequencer.Schedule(new CancellableWorkItem(() => values.Add(1))))
            .ThrowsExactly<InvalidOperationException>();
        await Assert.That(values).IsEmpty();
        var rejectedHandler = dispatcher.LastHandler;
        dispatcher.AcceptsPosts = true;
        sequencer.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)));
        await Assert.That(dispatcher.LastHandler).IsSameReferenceAs(rejectedHandler);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Work queued from inside a callback waits for a later drain.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ReentrantScheduleRunsInTheNextBatch()
    {
        ManualDispatcher dispatcher = new();
        var sequencer = dispatcher.Create();
        List<int> values = [];
        sequencer.Schedule(new CancellableWorkItem(() =>
        {
            values.Add(1);
            sequencer.Schedule(new CancellableWorkItem(() => values.Add(SecondValue)));
        }));
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(FirstBatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Delayed callbacks retain their due time and honor cancellation.</summary>
    /// <param name="cancel">Whether cancellation precedes delivery.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedScheduleWaitsForItsCallback(bool cancel)
    {
        ManualDispatcher dispatcher = new();
        var sequencer = dispatcher.Create();
        var calls = 0;
        CancellableWorkItem item = new(() => calls++);
        sequencer.Schedule(item, long.MaxValue);
        await Assert.That(calls).IsEqualTo(0);
        await Assert.That(dispatcher.Drains).IsEmpty();
        var pending = dispatcher.Delays.Dequeue();
        await Assert.That(pending.Due).IsEqualTo(long.MaxValue);
        if (cancel)
        {
            item.Dispose();
        }

        DispatchSequencerState.RunIfActive(pending.Item);
        await Assert.That(calls).IsEqualTo(cancel ? 0 : 1);
    }

    /// <summary>
    /// When its timer fires, a delayed work timer posts the work at the sequencer's priority, and the work runs unless it
    /// was cancelled first.
    /// </summary>
    /// <param name="cancelled">Whether the work item is cancelled before the posted callback runs.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedWorkTimerPostsTheWorkWhenItsTimerFires(bool cancelled)
    {
        ManualDispatcher dispatcher = new();
        var ran = 0;
        CancellableWorkItem item = new(() => ran++);
        using var timer = DispatcherQueueSequencer.DelayedWorkTimer.Create(dispatcher.Create(), item);

        timer.OnElapsed();
        if (cancelled)
        {
            item.Dispose();
        }

        await Assert.That(dispatcher.Drains).Count().IsEqualTo(1);
        await Assert.That(dispatcher.LastPriority).IsEqualTo(DispatcherQueuePriority.High);
        dispatcher.Drains.Dequeue()();
        await Assert.That(ran).IsEqualTo(cancelled ? 0 : 1);
    }

    /// <summary>Schedules delayed work one millisecond ahead that schedules the next round when it runs.</summary>
    /// <param name="sequencer">The sequencer to schedule on.</param>
    /// <param name="rounds">The number of rounds left, including this one.</param>
    /// <param name="done">Called when the last round runs.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ScheduleChain(DispatcherQueueSequencer sequencer, int rounds, Action done) =>
        sequencer.Schedule(
            new CancellableWorkItem(() =>
            {
                if (rounds == 1)
                {
                    done();
                    return;
                }

                ScheduleChain(sequencer, rounds - 1, done);
            }),
            sequencer.Timestamp + (System.Diagnostics.Stopwatch.Frequency / MillisecondsPerSecond));

    /// <summary>Schedules delayed work items that each hold a payload, and tracks the payloads weakly.</summary>
    /// <param name="sequencer">The sequencer to schedule on.</param>
    /// <param name="count">The number of work items.</param>
    /// <param name="allRan">Completed when every work item has run.</param>
    /// <returns>Weak references to the payloads.</returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] ScheduleTrackedPayloads(DispatcherQueueSequencer sequencer, int count, TaskCompletionSource allRan)
    {
        var remaining = count;
        var payloads = new WeakReference[count];
        var dueTimestamp = sequencer.Timestamp + (System.Diagnostics.Stopwatch.Frequency / MillisecondsPerSecond);
        for (var i = 0; i < count; i++)
        {
            var payload = new byte[1024];
            payloads[i] = new(payload);
            sequencer.Schedule(
                new CancellableWorkItem(() =>
                {
                    GC.KeepAlive(payload);
                    if (Interlocked.Decrement(ref remaining) == 0)
                    {
                        allRan.SetResult();
                    }
                }),
                dueTimestamp);
        }

        return payloads;
    }

    /// <summary>Retains callbacks until they are explicitly delivered.</summary>
    private sealed class ManualDispatcher
    {
        /// <summary>Gets the queued drains.</summary>
        public Queue<DispatcherQueueHandler> Drains { get; } = new();

        /// <summary>Gets delayed work and requested timestamps.</summary>
        public Queue<(IWorkItem Item, long Due)> Delays { get; } = new();

        /// <summary>Gets or sets whether enqueue attempts succeed.</summary>
        public bool AcceptsPosts { get; set; } = true;

        /// <summary>Gets the most recently posted handler.</summary>
        public DispatcherQueueHandler? LastHandler { get; private set; }

        /// <summary>Gets the priority of the most recent post.</summary>
        public DispatcherQueuePriority LastPriority { get; private set; }

        /// <summary>Creates a sequencer using the retained callbacks.</summary>
        /// <returns>The sequencer.</returns>
        public DispatcherQueueSequencer Create() =>
            new(DispatcherQueuePriority.High, TryEnqueue, (item, due) => Delays.Enqueue((item, due)));

        /// <summary>Accepts or rejects a drain without executing it.</summary>
        /// <param name="priority">The requested priority.</param>
        /// <param name="handler">The drain callback.</param>
        /// <returns>Whether the callback was accepted.</returns>
        private bool TryEnqueue(DispatcherQueuePriority priority, DispatcherQueueHandler handler)
        {
            LastPriority = priority;
            LastHandler = handler;
            if (!AcceptsPosts)
            {
                return false;
            }

            Drains.Enqueue(handler);
            return true;
        }
    }
}
