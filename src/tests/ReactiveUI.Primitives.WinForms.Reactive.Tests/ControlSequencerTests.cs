// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Reactive.Concurrency;
using TUnit.Assertions.Enums;

namespace ReactiveUI.Primitives.WinForms.Reactive.Tests;

/// <summary>Tests control dispatch with manually delivered callbacks and handle notifications.</summary>
public sealed partial class ControlSequencerTests
{
    /// <summary>The public constructor retains the control without creating its native window handle.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Constructor_RetainsControlWithoutCreatingHandle()
    {
        using var control = CreateControl();
        ControlSequencer scheduler = new(control);

        await Assert.That(scheduler.Control).IsSameReferenceAs(control);
        await Assert.That(control.IsHandleCreated).IsFalse();
    }

    /// <summary>Work rejected before handle creation is retried in order when the handle becomes ready.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task HandleCreatedRetriesQueuedWorkAndSkipsCancellation()
    {
        using var control = CreateControl();
        Queue<Action> drains = new();
        var ready = false;
        ControlSequencer scheduler = new(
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
        using var first = scheduler.Schedule(() => values.Add(1));
        var cancelled = scheduler.Schedule(() => values.Add(0));
        using var second = scheduler.Schedule(TimeSpan.Zero, () => values.Add(SecondValue));
        cancelled.Dispose();
        await Assert.That(scheduler.Control).IsSameReferenceAs(control);
        await Assert.That(drains).IsEmpty();
        await Assert.That(values).IsEmpty();
        ready = true;
        scheduler.OnHandleCreated(control, EventArgs.Empty);
        await Assert.That(drains).Count().IsEqualTo(1);
        drains.Dequeue()();
        await Assert.That(values).IsEquivalentTo([1, SecondValue], EqualityComparer<int>.Default, CollectionOrdering.Matching);
        scheduler.OnHandleCreated(control, EventArgs.Empty);
        await Assert.That(drains).IsEmpty();
    }

    /// <summary>Disposal cancels a delayed timer and suppresses even a late callback.</summary>
    /// <param name="cancel">Whether to cancel before delivery.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedScheduleHonorsCancellationBeforeDelivery(bool cancel)
    {
        using var control = CreateControl();
        Queue<Action> drains = new();
        ManualDelayScheduler delayed = new();
        ControlSequencer scheduler = new(
            control,
            drain =>
            {
                drains.Enqueue(drain);
                return true;
            },
            delayed);
        var calls = 0;
        var delay = TimeSpan.FromSeconds(1);
        var handle = scheduler.Schedule(delay, () => calls++);
        var pending = delayed.Callbacks.Dequeue();
        await Assert.That(pending.Delay).IsEqualTo(delay);
        await Assert.That(calls).IsEqualTo(0);
        if (cancel)
        {
            handle.Dispose();
        }

        pending.Callback();
        drains.Dequeue()();
        await Assert.That(pending.Cancellation.IsDisposed).IsEqualTo(cancel);
        await Assert.That(calls).IsEqualTo(cancel ? 0 : 1);
        if (cancel)
        {
            return;
        }

        handle.Dispose();
    }

    /// <summary>Retains delayed actions and permits explicit late delivery after cancellation.</summary>
    private sealed class ManualDelayScheduler : IScheduler
    {
        /// <summary>Gets pending callbacks and their cancellation handles.</summary>
        public Queue<(Action Callback, TimeSpan Delay, SingleAssignmentDisposable Cancellation)> Callbacks { get; } = new();

        /// <inheritdoc/>
        public DateTimeOffset Now => DateTimeOffset.UnixEpoch;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable Schedule<TState>(TState state, Func<IScheduler, TState, IDisposable> action) =>
            Schedule(state, TimeSpan.Zero, action);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable Schedule<TState>(TState state, DateTimeOffset dueTime, Func<IScheduler, TState, IDisposable> action) =>
            Schedule(state, dueTime - Now, action);

        /// <inheritdoc/>
        public IDisposable Schedule<TState>(TState state, TimeSpan dueTime, Func<IScheduler, TState, IDisposable> action)
        {
            SingleAssignmentDisposable cancellation = new();
            Callbacks.Enqueue((() => cancellation.Disposable = action(this, state), dueTime, cancellation));
            return cancellation;
        }
    }
}
