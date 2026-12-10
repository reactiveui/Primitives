// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Tests that operator coordinators drop notifications after termination or disposal.</summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>The virtual quiet period used by guard tests.</summary>
    private static readonly TimeSpan GuardPeriod = TimeSpan.FromMilliseconds(50);

    /// <summary>Verifies <c>Pair</c> drops values that arrive after the paired sequence has completed.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task PairDropsValuesDeliveredAfterTheZippedSequenceCompletes()
    {
        IObserver<int>? left = null;
        RecordingWitness<int> witness = new();
        using var subscription = new ScriptedObservable<int>(observer => left = observer)
            .Pair(Signal.None<int>(), static (first, second) => first + second)
            .Subscribe(witness);
        await Assert.That(witness.Completed).IsEqualTo(1);
        left!.OnNext(One);
        await Assert.That(witness.Values.Count).IsEqualTo(0);
        await Assert.That(witness.Completed).IsEqualTo(1);
    }

    /// <summary>
    /// Verifies the <c>FlatMap</c> and <c>SelectMany</c> forms ignore a second outer completion while an inner sequence
    /// is still running, and complete only when that inner sequence does.
    /// </summary>
    /// <param name="rxName">Whether to call <c>SelectMany</c>, which has its own coordinators, rather than <c>FlatMap</c>.</param>
    /// <param name="withResultSelector">Whether to use the overload that projects each inner value with its outer value.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task FlatMapIgnoresASecondOuterCompletionWhileAnInnerIsRunning(bool rxName, bool withResultSelector)
    {
        IObserver<int>? outer = null;
        IObserver<int>? inner = null;
        RecordingWitness<int> witness = new();
        var source = new ScriptedObservable<int>(observer => outer = observer);
        var innerSource = new ScriptedObservable<int>(observer => inner = observer);
        var flattened = (rxName, withResultSelector) switch
        {
            (false, false) => source.FlatMap(_ => innerSource),
            (false, true) => source.FlatMap(_ => innerSource, static (_, value) => value),
            (true, false) => source.SelectMany(_ => innerSource),
            _ => source.SelectMany(_ => innerSource, static (_, value) => value),
        };
        using var subscription = flattened.Subscribe(witness);

        outer!.OnNext(One);
        outer.OnCompleted();
        outer.OnCompleted();
        await Assert.That(witness.Completed).IsEqualTo(0);

        inner!.OnCompleted();
        await Assert.That(witness.Completed).IsEqualTo(1);
    }

    /// <summary>
    /// Verifies <c>Chain</c> ignores a second completion from an inner source that has already finished, and still
    /// completes once when the outer sequence does.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ChainIgnoresARepeatedInnerCompletion()
    {
        IObserver<IObservable<int>>? outer = null;
        IObserver<int>? inner = null;
        RecordingWitness<int> witness = new();
        using var subscription = new ScriptedObservable<IObservable<int>>(observer => outer = observer)
            .Chain()
            .Subscribe(witness);

        outer!.OnNext(new ScriptedObservable<int>(observer => inner = observer));
        inner!.OnNext(One);
        inner.OnCompleted();
        inner.OnCompleted();
        await Assert.That(witness.Completed).IsEqualTo(0);

        outer.OnCompleted();
        await Assert.That(witness.Values.SequenceEqual([One])).IsTrue();
        await Assert.That(witness.Completed).IsEqualTo(1);
    }

    /// <summary>
    /// Verifies an <c>Expire</c> timer that fires after completion but before it is released sends no timeout. The
    /// downstream completion handler runs the pending timer, which is the window a timer thread can hit.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ExpireTimerFiringAfterCompletionSendsNoTimeout()
    {
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        Exception? error = null;
        var completions = 0;
        using var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Expire(GuardPeriod, sequencer)
            .Subscribe(static _ => { }, ex => error = ex, () =>
            {
                completions++;
                sequencer.RunPending();
            });

        source!.OnCompleted();

        await Assert.That(error).IsNull();
        await Assert.That(completions).IsEqualTo(1);
    }

    /// <summary>Verifies disposing a <c>Blend</c> subscription stops values from the inner sequences.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task BlendStopsForwardingInnerValuesOnceTheSubscriptionIsDisposed()
    {
        Signal<IObservable<int>> outer = new();
        Signal<int> inner = new();
        RecordingWitness<int> witness = new();
        var subscription = outer.Blend().Subscribe(witness);
        outer.OnNext(inner);
        inner.OnNext(One);
        subscription.Dispose();
        inner.OnNext(Two);
        await Assert.That(witness.Values.SequenceEqual([One])).IsTrue();
        await Assert.That(inner.HasObservers).IsFalse();
    }

    /// <summary>Verifies <c>Shift</c> drops the values a source delivers after its completion.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ShiftDropsValuesDeliveredAfterTheSourceCompletes()
    {
        IObserver<int>? source = null;
        RecordingWitness<int> witness = new();
        using var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Shift(TimeSpan.Zero, Sequencer.CurrentThread)
            .Subscribe(witness);
        source!.OnNext(One);
        source.OnCompleted();
        source.OnNext(Two);
        await Assert.That(witness.Values.SequenceEqual([One])).IsTrue();
        await Assert.That(witness.Completed).IsEqualTo(1);
    }

    /// <summary>Verifies <c>Calm</c> subscribes through the current-thread trampoline and emits the quiet value.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CalmOnTheCurrentThreadSequencerEmitsTheQuietValue()
    {
        Signal<int> source = new();
        List<int> values = [];
        using var subscription = source.Calm(TimeSpan.Zero, Sequencer.CurrentThread).Subscribe(values.Add);
        source.OnNext(One);
        source.OnNext(Two);
        source.OnCompleted();
        await Assert.That(values.SequenceEqual([One, Two])).IsTrue();
    }

    /// <summary>Verifies a stale <c>Calm</c> timer tick does not re-emit the value it delivered.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CalmIgnoresAStaleTimerTickAndPostTerminalNotifications()
    {
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        RecordingWitness<int> witness = new();
        using var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Calm(GuardPeriod, sequencer)
            .Subscribe(witness);
        source!.OnNext(One);
        sequencer.Advance(GuardPeriod);
        sequencer.RunPending();
        sequencer.RunStaleTick();
        await Assert.That(witness.Values.SequenceEqual([One])).IsTrue();
        source.OnCompleted();
        source.OnCompleted();
        source.OnError(new InvalidOperationException("late"));
        await Assert.That(witness.Completed).IsEqualTo(1);
        await Assert.That(witness.Errors.Count).IsEqualTo(0);
    }

    /// <summary>Verifies <c>Probe</c> drops a completion a disposed source keeps pushing.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ProbeDropsACompletionDeliveredAfterTheSubscriptionIsDisposed()
    {
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        RecordingWitness<int> witness = new();
        var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Probe(GuardPeriod, sequencer)
            .Subscribe(witness);
        source!.OnNext(One);
        subscription.Dispose();
        source.OnCompleted();
        await Assert.That(witness.Completed).IsEqualTo(0);
        await Assert.That(witness.Values.Count).IsEqualTo(0);
    }

    /// <summary>Verifies <c>Probe</c> drops an error a disposed source keeps pushing.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ProbeDropsAnErrorDeliveredAfterTheSubscriptionIsDisposed()
    {
        ManualSequencer sequencer = new();
        IObserver<int>? source = null;
        RecordingWitness<int> witness = new();
        var subscription = new ScriptedObservable<int>(observer => source = observer)
            .Probe(GuardPeriod, sequencer)
            .Subscribe(witness);
        source!.OnNext(One);
        subscription.Dispose();
        source.OnError(new InvalidOperationException("late"));
        await Assert.That(witness.Errors.Count).IsEqualTo(0);
        await Assert.That(witness.Values.Count).IsEqualTo(0);
    }

    /// <summary>Verifies disposing a <c>Reattempt</c> subscription stops the retried source.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ReattemptStopsForwardingOnceTheSubscriptionIsDisposed()
    {
        Signal<int> source = new();
        RecordingWitness<int> witness = new();
        var subscription = source.Reattempt(Two).Subscribe(witness);
        source.OnNext(One);
        subscription.Dispose();
        source.OnNext(Two);
        await Assert.That(witness.Values.SequenceEqual([One])).IsTrue();
        await Assert.That(source.HasObservers).IsFalse();
    }
}
