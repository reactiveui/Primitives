// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Extensions.Operators;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Tests ignored terminal handlers and scheduled action or transform failures.</summary>
public class ScheduledSourceObservableTests
{
    /// <summary>Sentinel value used by the emission tests.</summary>
    private const int Sentinel = 5;

    /// <summary>Standard scheduler tick window.</summary>
    private const int WindowTicks = 50;

    /// <summary>Advance amount that exceeds the window once.</summary>
    private const int AdvancePastWindowTicks = 60;

    /// <summary>Exercises the intentionally-empty <c>OnError</c> body - source errors
    /// after a delayed-schedule subscribe are silently dropped, matching the original
    /// <c>Observable.Create</c> + <c>Subscribe(Action&lt;T&gt;)</c> semantics.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSourceErrors_ThenSilentlySwallowed()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        Exception? caught = null;
        List<int> results = [];
        using var sub = ((IObservable<int>)subject).Schedule(TimeSpan.FromTicks(WindowTicks), scheduler)
            .Subscribe(results.Add, ex => caught = ex, static () => { });
        subject.OnError(new InvalidOperationException("dropped"));
        await Assert.That(caught).IsNull();
        await Assert.That(results).IsEmpty();
    }

    /// <summary>Exercises the intentionally-empty <c>OnCompleted</c> body - source
    /// completion after a delayed-schedule subscribe is silently dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSourceCompletes_ThenSilentlySwallowed()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        var completed = false;
        List<int> results = [];
        using var sub = ((IObservable<int>)subject).Schedule(TimeSpan.FromTicks(WindowTicks), scheduler)
            .Subscribe(results.Add, () => completed = true);
        subject.OnCompleted();
        await Assert.That(completed).IsFalse();
        await Assert.That(results).IsEmpty();
    }

    /// <summary>Exercises the <c>EmitState.Emit</c> catch block - when the configured
    /// side-effect throws inside the scheduled callback, the exception is forwarded to
    /// the downstream <c>OnError</c>.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenScheduledActionThrows_ThenForwardsErrorToDownstream()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        Exception? caught = null;
        InvalidOperationException expected = new("action-threw");
        Action<int> throwing = _ => throw expected;
        using var sub = ((IObservable<int>)subject).Schedule(TimeSpan.FromTicks(WindowTicks), scheduler, throwing)
            .Subscribe(
                static _ => { },
                ex => caught = ex);
        subject.OnNext(Sentinel);
        scheduler.AdvanceBy(AdvancePastWindowTicks);
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Exercises the same catch block via the transform overload - when the
    /// transform throws inside the scheduled callback, the exception flows to
    /// downstream <c>OnError</c>.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenScheduledTransformThrows_ThenForwardsErrorToDownstream()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        Exception? caught = null;
        InvalidOperationException expected = new("transform-threw");
        Func<int, int> throwing = _ => throw expected;
        using var sub = ((IObservable<int>)subject).Schedule(TimeSpan.FromTicks(WindowTicks), scheduler, throwing)
            .Subscribe(
                static _ => { },
                ex => caught = ex);
        subject.OnNext(Sentinel);
        scheduler.AdvanceBy(AdvancePastWindowTicks);
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Disposing the subscription cancels values that are still waiting on the sequencer.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenDisposedWhileValuesWait_ThenTheyAreNeverDelivered()
    {
        // A raw observer: the lambda Subscribe overloads stop forwarding after disposal themselves and would hide a leak.
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        ProtocolWitness<int> witness = new();
        var sub = ((IObservable<int>)subject).Schedule(TimeSpan.FromTicks(WindowTicks), scheduler).Subscribe(witness);
        subject.OnNext(Sentinel);

        sub.Dispose();
        witness.MarkDisposed();
        scheduler.AdvanceBy(AdvancePastWindowTicks);

        await Assert.That(witness.Values).IsEqualTo(0);
        await Assert.That(witness.FollowedTheRules).IsTrue();
        await Assert.That(subject.HasObservers).IsFalse();
    }

    /// <summary>
    /// A value whose work had already started when the subscription was disposed is dropped: the action does not run and
    /// nothing reaches the observer. Only a dispose that races the sequencer's thread reaches this, so the test calls
    /// the witness directly to make it repeatable.
    /// </summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenWorkStartsAfterDisposal_ThenTheValueIsDropped()
    {
        ProtocolWitness<int> witness = new();
        var actionRuns = 0;
        ScheduledSourceObservable<int>.ScheduledSourceWitness sink = new(
            witness,
            ScheduleConfig<int>.Immediate(new VirtualClock()).WithAction(_ => actionRuns++));

        sink.Dispose();
        witness.MarkDisposed();
        sink.Emit(new(), Sentinel);

        await Assert.That(actionRuns).IsEqualTo(0);
        await Assert.That(witness.Values).IsEqualTo(0);
        await Assert.That(witness.FollowedTheRules).IsTrue();
    }

    /// <summary>
    /// After the transform throws, the error is the last notification: values already waiting are dropped, and the
    /// source is unsubscribed.
    /// </summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenScheduledTransformThrows_ThenLaterValuesAreNotDelivered()
    {
        // A raw observer: the lambda Subscribe overloads ignore calls after an error themselves and would hide one.
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        ProtocolWitness<int> witness = new();
        InvalidOperationException expected = new("transform-threw");
        using var sub = ((IObservable<int>)subject)
            .Schedule(TimeSpan.FromTicks(WindowTicks), scheduler, v => v == Sentinel ? throw expected : v)
            .Subscribe(witness);
        subject.OnNext(Sentinel);
        subject.OnNext(Sentinel + 1);

        scheduler.AdvanceBy(AdvancePastWindowTicks);

        await Assert.That(witness.Terminals).IsEqualTo(1);
        await Assert.That(witness.Values).IsEqualTo(0);
        await Assert.That(witness.FollowedTheRules).IsTrue();
        await Assert.That(subject.HasObservers).IsFalse();
    }
}
