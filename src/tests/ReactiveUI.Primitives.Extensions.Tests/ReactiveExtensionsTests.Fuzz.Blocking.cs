// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.ComponentModel;
using CsCheck;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Extensions.Tests;

/// <summary>
/// Properties for the extension helpers that block, schedule, limit or observe rather than transform a signal:
/// the blocking waits, limited concurrency, safe scheduling, property observation and the continuation lock.
/// </summary>
public partial class ReactiveExtensionsTests
{
    /// <summary>The most values in a generated list.</summary>
    private const int BlockingListLength = 8;

    /// <summary>How many items reach the observer of a single-use continuation: the held one and the one sent after release.</summary>
    private const int PhasesPerItem = 2;

    /// <summary>How long a blocking wait may take before the property fails; every source here ends synchronously.</summary>
    private static readonly TimeSpan BlockingTimeout = TimeSpan.FromSeconds(5);

    /// <summary>
    /// For any values, optionally followed by an error, every blocking wait returns the last value or the error the
    /// source ended with, with and without a sequencer and a timeout.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task BlockingWaitsReportHowTheSourceEndedForAnyValues() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, BlockingListLength], Gen.Bool).Sample(static (values, fail) =>
        {
            InvalidOperationException error = new("Fuzzed blocking failure");
            var source = fail ? values.ToObservable().Concat(Signal.Fail<int>(error)) : values.ToObservable();
            var last = values.Length == 0 ? 0 : values[^1];
            var expectedError = fail ? error : null;
            ISequencer immediate = Sequencer.Immediate;

            var valuesMatch = source.WaitForValue() == last
                && source.WaitForValue(BlockingTimeout) == last
                && source.WaitForValue(immediate) == last
                && source.WaitForValue(immediate, BlockingTimeout) == last;
            var errorsMatch = ReferenceEquals(source.WaitForError(), expectedError)
                && ReferenceEquals(source.WaitForError(BlockingTimeout), expectedError)
                && ReferenceEquals(source.WaitForError(immediate), expectedError)
                && ReferenceEquals(source.WaitForError(immediate, BlockingTimeout), expectedError)
                && ReferenceEquals(source.SubscribeGetError(), expectedError);
            return valuesMatch && errorsMatch && CompletionWaitsMatch(source.Map(static _ => RxVoid.Default), expectedError);
        })).ThrowsNothing();

    /// <summary>For any tasks and any limit, limited concurrency delivers every task result once.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WithLimitedConcurrencyDeliversEveryResultForAnyTasks() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, BlockingListLength], Gen.Int[1, BlockingListLength]).Sample(static (values, limit) =>
        {
            List<int> results = [];
            var completed = 0;
            using var subscription = values.Select(Task.FromResult).WithLimitedConcurrency(limit)
                .Subscribe(results.Add, static _ => { }, () => completed++);
            return completed == 1 && results.Order().SequenceEqual(values.Order());
        })).ThrowsNothing();

    /// <summary>
    /// For any schedule of immediate and delayed actions, safe scheduling runs each action once on a sequencer, and
    /// runs it straight away when there is no sequencer.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ScheduleSafeRunsEachActionOnceForAnyDelays() =>
        await Assert.That(static () => Gen.Int[0, BlockingListLength].Array[0, BlockingListLength].Sample(static delays =>
        {
            VirtualClock clock = new();
            var onClock = 0;
            var inline = 0;
            foreach (var delay in delays)
            {
                using var scheduled = delay == 0
                    ? clock.ScheduleSafe(() => onClock++)
                    : clock.ScheduleSafe(TimeSpan.FromTicks(delay), () => onClock++);
                using var direct = delay == 0
                    ? ((ISequencer?)null).ScheduleSafe(() => inline++)
                    : ((ISequencer?)null).ScheduleSafe(TimeSpan.FromTicks(delay), () => inline++);
            }

            var beforeClock = onClock;
            clock.AdvanceBy(TimeSpan.FromTicks(BlockingListLength + 1));
            return inline == delays.Length && beforeClock <= delays.Length && onClock == beforeClock;
        })).ThrowsNothing();

    /// <summary>For any sequence of property values, the property observable sends the starting value and each change.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ToPropertyObservableSendsEachChangeForAnyValues() =>
        await Assert.That(static () => Gen.Int[0, BlockingListLength].Array[0, BlockingListLength].Sample(static values =>
        {
            FuzzNotifyingOwner owner = new();
            List<int> seen = [];
            List<int> expected = [owner.Value];
            using (owner.ToPropertyObservable(static o => o.Value).Subscribe(seen.Add))
            {
                foreach (var value in values)
                {
                    if (value != owner.Value)
                    {
                        expected.Add(value);
                    }

                    owner.Value = value;
                }
            }

            owner.Value = BlockingListLength + 1;
            return seen.SequenceEqual(expected);
        })).ThrowsNothing();

    /// <summary>
    /// For any items and either handoff form, a continuation is single-use: while its first handoff is held every
    /// later item is dropped, releasing the handle finishes that handoff, and a handoff begun afterwards fails.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ContinuationIsSingleUseForAnyItems() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[1, BlockingListLength], Gen.Bool).Sample(static (items, useValueTask) =>
        {
            Continuation continuation = new();
            List<int> seen = [];
            var observer = Witness.Create<(int Value, IDisposable Sync)>(pair => seen.Add(pair.Value));
            var first = Handoff(continuation, items[0], observer, useValueTask);
            var laterDropped = true;
            foreach (var item in items[1..])
            {
                laterDropped &= Handoff(continuation, item, observer, useValueTask).IsCompletedSuccessfully;
            }

            var heldUntilRelease = !first.IsCompleted;
            continuation.Dispose();
            var afterRelease = Handoff(continuation, items[0], observer, useValueTask);
            return heldUntilRelease && laterDropped && first.IsCompletedSuccessfully && continuation.CompletedPhases == 1
                && afterRelease.Exception?.InnerException is ObjectDisposedException
                && seen.Count == PhasesPerItem && seen[0] == items[0];
        })).ThrowsNothing();

    /// <summary>Checks every completion wait on a source of <see cref="RxVoid"/> against the error it ends with.</summary>
    /// <param name="source">The source.</param>
    /// <param name="expectedError">The error the source ends with, or <see langword="null"/>.</param>
    /// <returns>Whether every wait agreed.</returns>
    private static bool CompletionWaitsMatch(IObservable<RxVoid> source, Exception? expectedError)
    {
        source.SubscribeAndComplete();
        ISequencer immediate = Sequencer.Immediate;
        Action[] waits =
        [
            source.WaitForCompletion,
            () => source.WaitForCompletion(BlockingTimeout),
            () => source.WaitForCompletion(immediate),
            () => source.WaitForCompletion(immediate, BlockingTimeout),
        ];
        foreach (var wait in waits)
        {
            try
            {
                wait();
                if (expectedError is not null)
                {
                    return false;
                }
            }
            catch (InvalidOperationException thrown) when (ReferenceEquals(thrown, expectedError))
            {
            }
        }

        return ReferenceEquals(source.SubscribeGetError(), expectedError);
    }

    /// <summary>Starts one handoff through either the task form or the value-task form.</summary>
    /// <param name="continuation">The continuation.</param>
    /// <param name="item">The item to hand off.</param>
    /// <param name="observer">The observer receiving the item.</param>
    /// <param name="useValueTask">Whether to use the value-task form.</param>
    /// <returns>The handoff task.</returns>
    private static Task Handoff(Continuation continuation, int item, IObserver<(int Value, IDisposable Sync)> observer, bool useValueTask) =>
        useValueTask ? continuation.LockValueTask(item, observer).AsTask() : continuation.Lock(item, observer);

    /// <summary>An owner whose single property raises a change notification when its value changes.</summary>
    private sealed class FuzzNotifyingOwner : INotifyPropertyChanged
    {
        /// <inheritdoc/>
        public event PropertyChangedEventHandler? PropertyChanged;

        /// <summary>Gets or sets the observed value.</summary>
        public int Value
        {
            get;
            set
            {
                if (field == value)
                {
                    return;
                }

                field = value;
                PropertyChanged?.Invoke(this, new(nameof(Value)));
            }
        }
    }
}
