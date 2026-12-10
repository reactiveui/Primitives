// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Runtime.CompilerServices;
using Microsoft.UI.Dispatching;
using ReactiveUI.Primitives.Reactive.Concurrency;
using TUnit.Assertions.Enums;

namespace ReactiveUI.Primitives.WinUI.Reactive.Tests;

/// <summary>Tests dispatcher queue batching, rejection, and cancellation through controlled callbacks.</summary>
public sealed partial class DispatcherQueueSequencerTests
{
    /// <summary>The delay for timers that are left to fire.</summary>
    private static readonly TimeSpan ShortDelay = TimeSpan.FromMilliseconds(1);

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

            await Assert.That(defaults.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(defaults.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
            await Assert.That(selected.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(selected.Priority).IsEqualTo(DispatcherQueuePriority.High);
            await Assert.That(adapted.DispatcherQueue).IsSameReferenceAs(queue);
            await Assert.That(adapted.Priority).IsEqualTo(DispatcherQueuePriority.Normal);
        }
        finally
        {
            await controller.ShutdownQueueAsync();
        }
    }

    /// <summary>Queued actions preserve order and cancellation until the drain runs.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ScheduleCoalescesOrderedWorkAndSkipsCancellation()
    {
        ManualDispatcher dispatcher = new();
        var scheduler = dispatcher.Create();
        List<int> values = [];
        using var first = scheduler.Schedule(() => values.Add(1));
        var cancelled = scheduler.Schedule(() => values.Add(0));
        using var second = scheduler.Schedule(TimeSpan.Zero, () => values.Add(SecondValue));
        cancelled.Dispose();
        await Assert.That(values).IsEmpty();
        await Assert.That(dispatcher.Drains).Count().IsEqualTo(1);
        await Assert.That(dispatcher.LastPriority).IsEqualTo(DispatcherQueuePriority.High);
        await Assert.That(scheduler.Priority).IsEqualTo(DispatcherQueuePriority.High);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>A rejected post retains queued actions and reuses its cached callback on retry.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task RejectedPostCanRetryWithoutLosingQueuedWork()
    {
        ManualDispatcher dispatcher = new() { AcceptsPosts = false };
        var scheduler = dispatcher.Create();
        List<int> values = [];
        await Assert.That(() => scheduler.Schedule(() => values.Add(1)))
            .ThrowsExactly<InvalidOperationException>();
        await Assert.That(values).IsEmpty();
        var rejectedHandler = dispatcher.LastHandler;
        dispatcher.AcceptsPosts = true;
        using var next = scheduler.Schedule(() => values.Add(SecondValue));
        await Assert.That(dispatcher.LastHandler).IsSameReferenceAs(rejectedHandler);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Actions queued from inside a callback wait for a later drain.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ReentrantScheduleRunsInTheNextBatch()
    {
        ManualDispatcher dispatcher = new();
        var scheduler = dispatcher.Create();
        List<int> values = [];
        using var first = scheduler.Schedule(() =>
        {
            values.Add(1);
            _ = scheduler.Schedule(() => values.Add(SecondValue));
        });
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(FirstBatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
        dispatcher.Drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo(BatchValues, EqualityComparer<int>.Default, CollectionOrdering.Matching);
    }

    /// <summary>Timer cancellation suppresses a callback even when it is delivered late.</summary>
    /// <param name="cancel">Whether cancellation precedes delivery.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedScheduleHonorsCancellationBeforeDelivery(bool cancel)
    {
        ManualDispatcher dispatcher = new();
        var scheduler = dispatcher.Create();
        var calls = 0;
        var delay = TimeSpan.FromSeconds(1);
        var handle = scheduler.Schedule(delay, () => calls++);
        var pending = dispatcher.Delays.Dequeue();
        await Assert.That(calls).IsEqualTo(0);
        await Assert.That(dispatcher.Drains).IsEmpty();
        await Assert.That(pending.Delay).IsEqualTo(delay);
        if (cancel)
        {
            handle.Dispose();
        }

        pending.Callback();
        await Assert.That(pending.Cancellation.IsDisposed).IsEqualTo(cancel);
        await Assert.That(calls).IsEqualTo(cancel ? 0 : 1);
        if (cancel)
        {
            return;
        }

        handle.Dispose();
    }

    /// <summary>
    /// When its timer fires, a delayed work timer posts the work at the scheduler's priority, and the work runs once
    /// unless the timer was disposed first.
    /// </summary>
    /// <param name="disposedBeforeFiring">Whether the timer is disposed before its timer fires.</param>
    /// <param name="disposedBeforeRunning">Whether the timer is disposed after the post but before the posted work runs.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    public async Task DelayedWorkTimerRunsTheWorkOnceUnlessDisposed(bool disposedBeforeFiring, bool disposedBeforeRunning)
    {
        ManualDispatcher dispatcher = new();
        var ran = 0;
        var timer = DispatcherQueueSequencer.DelayedWorkTimer.Create(dispatcher.Create(), () => ran++);
        if (disposedBeforeFiring)
        {
            timer.Dispose();
        }

        timer.OnElapsed();
        if (disposedBeforeRunning)
        {
            timer.Dispose();
        }

        await Assert.That(dispatcher.LastHandler is not null).IsEqualTo(!disposedBeforeFiring);
        dispatcher.LastHandler?.Invoke();
        timer.Run();
        await Assert.That(ran).IsEqualTo(disposedBeforeFiring || disposedBeforeRunning ? 0 : 1);
        await Assert.That(dispatcher.LastPriority).IsEqualTo(disposedBeforeFiring ? default : DispatcherQueuePriority.High);
        timer.Dispose();
    }

    /// <summary>Schedules a delayed action that schedules the next round when it runs.</summary>
    /// <param name="scheduler">The scheduler to schedule on.</param>
    /// <param name="rounds">The number of rounds left, including this one.</param>
    /// <param name="done">Called when the last round runs.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ScheduleChain(DispatcherQueueSequencer scheduler, int rounds, Action done) =>
        _ = scheduler.Schedule(ShortDelay, () =>
        {
            if (rounds == 1)
            {
                done();
                return;
            }

            ScheduleChain(scheduler, rounds - 1, done);
        });

    /// <summary>Schedules delayed actions that each hold a payload, and tracks the payloads weakly.</summary>
    /// <param name="scheduler">The scheduler to schedule on.</param>
    /// <param name="count">The number of actions.</param>
    /// <param name="dueTime">The delay before each action runs.</param>
    /// <param name="allRan">Completed when every action has run; when <see langword="null"/>, each action is cancelled at once.</param>
    /// <returns>Weak references to the payloads.</returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] ScheduleTrackedPayloads(
        DispatcherQueueSequencer scheduler,
        int count,
        TimeSpan dueTime,
        TaskCompletionSource? allRan)
    {
        var remaining = count;
        var payloads = new WeakReference[count];
        for (var i = 0; i < count; i++)
        {
            var payload = new byte[1024];
            payloads[i] = new(payload);
            var handle = scheduler.Schedule(dueTime, () =>
            {
                GC.KeepAlive(payload);
                if (Interlocked.Decrement(ref remaining) == 0)
                {
                    allRan?.SetResult();
                }
            });
            if (allRan is null)
            {
                handle.Dispose();
            }
        }

        return payloads;
    }

    /// <summary>Retains callbacks until they are explicitly delivered.</summary>
    private sealed class ManualDispatcher
    {
        /// <summary>Gets queued drains.</summary>
        public Queue<DispatcherQueueHandler> Drains { get; } = new();

        /// <summary>Gets delayed callbacks and their cancellation handles.</summary>
        public Queue<(Action Callback, TimeSpan Delay, BooleanDisposable Cancellation)> Delays { get; } = new();

        /// <summary>Gets or sets whether enqueue attempts succeed.</summary>
        public bool AcceptsPosts { get; set; } = true;

        /// <summary>Gets the most recently posted handler.</summary>
        public DispatcherQueueHandler? LastHandler { get; private set; }

        /// <summary>Gets the priority of the most recent post.</summary>
        public DispatcherQueuePriority LastPriority { get; private set; }

        /// <summary>Creates a scheduler using the retained callbacks.</summary>
        /// <returns>The scheduler.</returns>
        public DispatcherQueueSequencer Create() =>
            new(DispatcherQueuePriority.High, TryEnqueue, (callback, delay) =>
            {
                BooleanDisposable cancellation = new();
                Delays.Enqueue((callback, delay, cancellation));
                return cancellation;
            });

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
