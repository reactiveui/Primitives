// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive;
using System.Reactive.Subjects;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Extensions.Operators;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Tests throttle delivery after replacement, termination, and disposal.</summary>
public class ThrottleObservableTests
{
    /// <summary>Tick window for advancing past the throttle in settle assertions.</summary>
    private const int SettleTicks = 100;

    /// <summary>Tick window for the throttle itself.</summary>
    private const int ThrottleTicks = 10;

    /// <summary>Tick offset that lands inside the throttle window.</summary>
    private const int HalfWindowTicks = 5;

    /// <summary>Tick advance guaranteed to fire any pending throttle scheduling.</summary>
    private const int AdvancePastWindowTicks = 200;

    /// <summary>Message used for synthesised source exceptions across the error-propagation tests.</summary>
    private const string SourceErrorMessage = "source error";

    /// <summary>Sample value 1 used by the predicate-walk tests.</summary>
    private const int Sample1 = 1;

    /// <summary>Verifies stale, duplicate, and disposed throttle callbacks cannot emit.</summary>
    /// <returns>A task representing the asynchronous test operation.</returns>
    [Test]
    public async Task ThrottleCallbacksEmitOnlyTheCurrentValueOnce()
    {
        const int First = 1;
        const int Latest = 2;
        const int Disposed = 3;
        List<int> values = [];
        VirtualClock scheduler = new();
        ThrottleObservable<int>.ThrottleSink sink = new(
            Observer.Create<int>(values.Add),
            TimeSpan.FromTicks(1),
            scheduler);
        sink.OnNext(First);
        sink.OnNext(Latest);
        sink.Emit(First);
        await Assert.That(values).IsEmpty();
        sink.Emit(Latest);
        sink.Emit(Latest);
        sink.OnNext(Disposed);
        sink.Dispose();
        sink.Emit(Disposed);
        await Assert.That(values).IsCollectionEqualTo([Latest]);
    }

    /// <summary>Verifies that an <c>OnNext</c> arriving after the source has already completed is silently dropped by the throttle sink.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenOnNextAfterCompleted_ThenDropped() =>
        LateNotificationAssertions.NextAfterCompletedIsDroppedAsync(static (source, clock) => source.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), clock));

    /// <summary>Verifies that an <c>OnError</c> arriving after the source has already completed is silently dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenOnErrorAfterCompleted_ThenDropped() =>
        LateNotificationAssertions.ErrorAfterCompletedIsDroppedAsync(static (source, clock) => source.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), clock));

    /// <summary>Verifies that an <c>OnCompleted</c> arriving after a prior <c>OnError</c> is silently dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenOnCompletedAfterError_ThenDropped() =>
        LateNotificationAssertions.CompletedAfterErrorIsDroppedAsync(static (source, clock) => source.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), clock));

    /// <summary>Verifies a thread-pool sequencer driven by a virtual clock used as a time provider emits the latest value once the throttle window has passed.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSequencerRunsFromATimeProvider_ThenEmitsTheLatestValueAfterTheWindow()
    {
        const int Earlier = 1;
        const int Latest = 2;
        VirtualClock clock = new(DateTimeOffset.UnixEpoch);
        ThreadPoolSequencer sequencer = new(clock);
        SyncDirectSource<int> source = new();
        List<int> values = [];
        using var sub = source.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), sequencer).Subscribe(values.Add);

        source.Observer.OnNext(Earlier);
        clock.AdvanceBy(TimeSpan.FromTicks(HalfWindowTicks));
        source.Observer.OnNext(Latest);
        clock.AdvanceBy(TimeSpan.FromTicks(ThrottleTicks - 1));
        await Assert.That(values).IsEmpty();

        clock.AdvanceBy(TimeSpan.FromTicks(1));
        await Assert.That(values).IsCollectionEqualTo([Latest]);
    }

    /// <summary>Verifies a throwing downstream <c>OnNext</c> disposes the throttle sink and rethrows.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenDownstreamOnNextThrows_ThenDisposesAndRethrows()
    {
        VirtualClock scheduler = new();
        SyncDirectSource<int> source = new();
        InvalidOperationException expected = new("boom");
        using var sub = source.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), scheduler).Subscribe(
            ReactiveUI.Primitives.Advanced.Witness.Create<int>(_ => throw expected));

        source.Observer.OnNext(1);
        _ = Assert.Throws<InvalidOperationException>(() => scheduler.AdvanceBy(SettleTicks));
        await Assert.That(source.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies that <c>ThrottleOnScheduler</c> forwards source errors and cancels the pending emission.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenThrottleOnSchedulerSourceErrors_ThenForwardsErrorAndDropsPending()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<int> results = [];
        Exception? caught = null;
        InvalidOperationException expected = new(SourceErrorMessage);
        using var sub = subject.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), scheduler)
            .Subscribe(results.Add, ex => caught = ex);
        subject.OnNext(Sample1);
        subject.OnError(expected);
        scheduler.AdvanceBy(AdvancePastWindowTicks);
        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(results).IsEmpty();
    }

    /// <summary>Verifies that completion with a pending value flushes the latest value before completing.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenThrottleOnSchedulerCompletesWithPending_ThenFlushesLatestThenCompletes()
    {
        const int Pending = 7;
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        using var sub = subject.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), scheduler)
            .Subscribe(results.Add, () => completed = true);
        subject.OnNext(Pending);
        subject.OnCompleted();
        await Assert.That(results).IsCollectionEqualTo([Pending]);
        await Assert.That(completed).IsTrue();
    }

    /// <summary>Verifies that completion with no pending value just completes (no flushed value).</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenThrottleOnSchedulerCompletesEmpty_ThenCompletesWithoutValue()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        using var sub = subject.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), scheduler)
            .Subscribe(results.Add, () => completed = true);
        subject.OnCompleted();
        await Assert.That(results).IsEmpty();
        await Assert.That(completed).IsTrue();
    }

    /// <summary>Verifies that disposing a throttle subscription stops further deliveries even when a scheduled
    /// emission was already enqueued.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenThrottleOnSchedulerDisposed_ThenScheduledEmissionDropped()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<int> results = [];
        var sub = subject.ThrottleOnScheduler(TimeSpan.FromTicks(ThrottleTicks), scheduler).Subscribe(results.Add);
        subject.OnNext(Sample1);
        sub.Dispose();
        scheduler.AdvanceBy(AdvancePastWindowTicks);
        await Assert.That(results).IsEmpty();
    }
}
