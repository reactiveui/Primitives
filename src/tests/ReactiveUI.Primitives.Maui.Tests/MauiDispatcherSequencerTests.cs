// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using Microsoft.Maui.Dispatching;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Maui.Tests;

/// <summary>Tests <see cref="MauiDispatcherSequencer"/>'s immediate and time-based dispatch paths through a fake <see cref="IDispatcher"/>.</summary>
public sealed partial class MauiDispatcherSequencerTests
{
    /// <summary>Verifies the dispatcher extension method validates and adapts dispatchers.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ToSequencerValidatesAndAdaptsDispatcher()
    {
        const IDispatcher nullDispatcher = null!;
        await Assert.That(static () => nullDispatcher!.ToSequencer()).ThrowsExactly<ArgumentNullException>();

        FakeDispatcher dispatcher = new();
        var sequencer = dispatcher.ToSequencer();

        await Assert.That(sequencer).IsNotNull();
    }

    /// <summary>Verifies immediate work is marshalled through <see cref="IDispatcher.Dispatch(Action)"/> and executed.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ImmediateScheduleDispatchesAndExecutes()
    {
        FakeDispatcher dispatcher = new();
        MauiDispatcherSequencer sequencer = new(dispatcher);
        var executed = false;

        sequencer.Schedule(new DelegateWorkItem(() => executed = true));

        await Assert.That(executed).IsTrue();
        await Assert.That(dispatcher.DispatchCount).IsGreaterThan(0);
        await Assert.That(dispatcher.DispatchDelayedCount).IsEqualTo(0);
    }

    /// <summary>Verifies future work routes through <see cref="IDispatcher.DispatchDelayed(TimeSpan, Action)"/> with a positive delay.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task DelayedScheduleUsesDispatchDelayed()
    {
        FakeDispatcher dispatcher = new();
        MauiDispatcherSequencer sequencer = new(dispatcher);
        var executed = false;

        sequencer.Schedule(new DelegateWorkItem(() => executed = true), long.MaxValue);

        await Assert.That(executed).IsTrue();
        await Assert.That(dispatcher.DispatchDelayedCount).IsEqualTo(1);
        await Assert.That(dispatcher.LastDelay).IsGreaterThan(TimeSpan.Zero);
    }

    /// <summary>Verifies a due timestamp that is not in the future takes the immediate path rather than the delayed timer.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task PastDueTimestampUsesImmediatePath()
    {
        FakeDispatcher dispatcher = new();
        MauiDispatcherSequencer sequencer = new(dispatcher);
        var executed = false;

        // A timestamp read before the call cannot be later than the monotonic clock the sequencer reads inside it.
        var due = sequencer.Timestamp;
        sequencer.Schedule(new DelegateWorkItem(() => executed = true), due);

        await Assert.That(executed).IsTrue();
        await Assert.That(dispatcher.DispatchCount).IsGreaterThan(0);
        await Assert.That(dispatcher.DispatchDelayedCount).IsEqualTo(0);
    }

    /// <summary>Verifies a burst of immediate work items all execute in FIFO order.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ImmediateBurstExecutesInOrder()
    {
        FakeDispatcher dispatcher = new();
        MauiDispatcherSequencer sequencer = new(dispatcher);
        List<int> values = [];

        foreach (var value in ExpectedBurst)
        {
            var captured = value;
            sequencer.Schedule(new DelegateWorkItem(() => values.Add(captured)));
        }

        await Assert.That(values).IsEquivalentTo(ExpectedBurst, EqualityComparer<int>.Default, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    /// <summary>Verifies the sequencer surfaces the shared dispatch clock through both clock properties.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ClockPropertiesReportTheSharedDispatchClock()
    {
        FakeDispatcher dispatcher = new();
        MauiDispatcherSequencer sequencer = new(dispatcher);
        var before = sequencer.Timestamp;

        await Assert.That(sequencer.Now).IsGreaterThan(DateTimeOffset.MinValue);
        await Assert.That(sequencer.Timestamp).IsGreaterThanOrEqualTo(before);
    }

    /// <summary>Work item that invokes a delegate when executed.</summary>
    private sealed class DelegateWorkItem : IWorkItem
    {
        /// <summary>The action to run on execution.</summary>
        private readonly Action _action;

        /// <summary>Initializes a new instance of the <see cref="DelegateWorkItem"/> class.</summary>
        /// <param name="action">The action to run on execution.</param>
        public DelegateWorkItem(Action action) => _action = action;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Execute() => _action();
    }
}
