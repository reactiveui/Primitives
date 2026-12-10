// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Extensions.Tests;

/// <summary>Tests for ReactiveExtensionsTests.</summary>
[System.Diagnostics.DebuggerDisplay("ReactiveExtensionsTests: {nameof(ReactiveExtensionsTests),nq}")]
public partial class ReactiveExtensionsTests
{
    /// <summary>Tests BufferUntil with character delimiters.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task BufferUntil_WithStartAndEndChars_BuffersCorrectly()
    {
        using Subject<char> subject = new();
        List<string> results = [];
        using var sub = subject.BufferUntil('<', '>').Subscribe(results.Add);
        subject.OnNext('a');
        subject.OnNext('<');
        subject.OnNext('t');
        subject.OnNext('e');
        subject.OnNext('s');
        subject.OnNext('t');
        subject.OnNext('>');
        subject.OnNext('b');
        subject.OnNext('<');
        subject.OnNext('d');
        subject.OnNext('a');
        subject.OnNext('t');
        subject.OnNext('a');
        subject.OnNext('>');
        subject.OnCompleted();
        using (Assert.Multiple())
        {
            await Assert.That(results).Count().IsEqualTo(SampleValue2);
            await Assert.That(results[0]).IsEqualTo("<test>");
            await Assert.That(results[1]).IsEqualTo("<data>");
        }
    }

    /// <summary>Verifies a frame of exactly the limit is delivered, and one character more sends an error and unsubscribes.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilFrameIsLongerThanTheLimit_ThenErrorsAndUnsubscribes()
    {
        const int MaxLength = 4;
        using Subject<char> subject = new();
        List<string> results = [];
        Exception? caught = null;
        using var sub = subject.BufferUntil('<', '>', MaxLength).Subscribe(results.Add, ex => caught = ex);

        foreach (var character in "<ab><abcd>")
        {
            subject.OnNext(character);
        }

        using (Assert.Multiple())
        {
            await Assert.That(results).IsCollectionEqualTo(["<ab>"]);
            await Assert.That(caught).IsTypeOf<InvalidOperationException>();
            await Assert.That(subject.HasObservers).IsFalse();
        }
    }

    /// <summary>Verifies a <see langword="null"/> limit lets a frame grow to any length.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilLimitIsNull_ThenLongFramesAreDelivered()
    {
        const int BodyLength = 1_000;
        const int DelimiterCount = 2;
        using Subject<char> subject = new();
        List<string> results = [];
        using var sub = subject.BufferUntil('<', '>', null).Subscribe(results.Add);

        subject.OnNext('<');
        for (var i = 0; i < BodyLength; i++)
        {
            subject.OnNext('a');
        }

        subject.OnNext('>');

        await Assert.That(results.Count).IsEqualTo(1);
        await Assert.That(results[0].Length).IsEqualTo(BodyLength + DelimiterCount);
    }

    /// <summary>Verifies a zero limit is rejected.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilLimitIsZero_ThenThrows()
    {
        using Subject<char> subject = new();

        await Assert.That(() => subject.BufferUntil('<', '>', 0)).ThrowsExactly<ArgumentOutOfRangeException>();
    }

    /// <summary>Verifies one value past the batch limit sends an error, drops the batch and unsubscribes.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilIdleBatchIsLargerThanTheLimit_ThenErrorsAndUnsubscribes()
    {
        VirtualClock scheduler = new();
        using Subject<int> subject = new();
        List<IList<int>> results = [];
        Exception? caught = null;
        using var sub = subject.BufferUntilIdle(TimeSpan.FromTicks(SchedulerWindowTicks), scheduler, SampleValue2)
            .Subscribe(results.Add, ex => caught = ex);

        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        subject.OnNext(SampleValue3);
        scheduler.AdvanceBy(SchedulerWindowTicks * SampleValue2);

        using (Assert.Multiple())
        {
            await Assert.That(results).IsEmpty();
            await Assert.That(caught).IsTypeOf<InvalidOperationException>();
            await Assert.That(subject.HasObservers).IsFalse();
        }
    }

    /// <summary>Verifies a <see langword="null"/> batch limit keeps every value until the source goes quiet.</summary>
    /// <param name="inactive">Whether to call the <c>BufferUntilInactive</c> name rather than <c>BufferUntilIdle</c>.</param>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WhenBufferUntilIdleLimitIsNull_ThenWholeBatchIsDelivered(bool inactive)
    {
        VirtualClock scheduler = new();
        using Subject<int> subject = new();
        List<IList<int>> results = [];
        var window = TimeSpan.FromTicks(SchedulerWindowTicks);
        var buffered = inactive
            ? subject.BufferUntilInactive(window, scheduler, null)
            : subject.BufferUntilIdle(window, scheduler, null);
        using var sub = buffered.Subscribe(results.Add);

        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        subject.OnNext(SampleValue3);
        scheduler.AdvanceBy(SchedulerWindowTicks * SampleValue2);

        await Assert.That(results).Count().IsEqualTo(1);
        await Assert.That(results[0]).IsCollectionEqualTo([1, SampleValue2, SampleValue3]);
    }

    /// <summary>Verifies a zero batch limit is rejected.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilIdleLimitIsZero_ThenThrows()
    {
        using Subject<int> subject = new();

        await Assert.That(() => subject.BufferUntilIdle(TimeSpan.FromTicks(SchedulerWindowTicks), new VirtualClock(), 0))
            .ThrowsExactly<ArgumentOutOfRangeException>();
    }

    /// <summary>Exercises <c>BufferUntilObservable</c>'s <c>OnError</c> forwarding -
    /// the observer hands the source's error straight to the downstream subscriber.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilSourceErrors_ThenForwardsError()
    {
        using Subject<char> subject = new();
        Exception? caught = null;
        InvalidOperationException expected = new("buffer-until-error");
        using var sub = subject.BufferUntil('<', '>').Subscribe(
            static _ => { },
            ex => caught = ex);
        subject.OnNext('a');
        subject.OnError(expected);
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Tests BufferUntil emits remaining buffered content when the source completes before the end delimiter.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task BufferUntil_WhenSourceCompletesWithPartialBuffer_EmitsRemainingContent()
    {
        using Subject<char> subject = new();
        List<string> results = [];
        var completed = false;
        using var sub = subject.BufferUntil('<', '>').Subscribe(results.Add, () => completed = true);
        subject.OnNext('x');
        subject.OnNext('<');
        subject.OnNext('a');
        subject.OnNext('b');
        subject.OnCompleted();
        using (Assert.Multiple())
        {
            await Assert.That(results).Count().IsEqualTo(1);
            await Assert.That(results[0]).IsEqualTo("<ab");
            await Assert.That(completed).IsTrue();
        }
    }

    /// <summary>Tests Conflate with minimum update period.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task Conflate_WithMinimumPeriod_DelaysUpdates()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<int> results = [];
        using var sub = subject.Conflate(TimeSpan.FromTicks(SchedulerWindowTicks), scheduler).Subscribe(results.Add);
        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        subject.OnNext(SampleValue3);
        scheduler.AdvanceBy(SchedulerWindowTicks + 1);
        using (Assert.Multiple())
        {
            await Assert.That(results).Count().IsEqualTo(1);
            await Assert.That(results[0]).IsEqualTo(SampleValue3);
        }
    }

    /// <summary>Tests Conflate completes after a pending delayed update has been emitted.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task Conflate_WithPendingDelayedUpdate_CompletesAfterFlush()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        using var sub = subject.Conflate(TimeSpan.FromTicks(SchedulerWindowTicks), scheduler)
            .Subscribe(results.Add, () => completed = true);
        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        subject.OnCompleted();
        await Assert.That(completed).IsFalse();
        scheduler.AdvanceBy(SchedulerWindowTicks + 1);
        using (Assert.Multiple())
        {
            await Assert.That(results).IsCollectionEqualTo([SampleValue2]);
            await Assert.That(completed).IsTrue();
        }
    }

    /// <summary>Tests BufferUntilIdle buffers values until idle period.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task BufferUntilIdle_BuffersUntilIdle()
    {
        const int IdleWindowMilliseconds = 100;
        const int WithinIdleWindowMilliseconds = 50;
        const int PastIdleWindowMilliseconds = 150;
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<IList<int>> results = [];
        _ = subject.BufferUntilIdle(TimeSpan.FromMilliseconds(IdleWindowMilliseconds), scheduler)
            .Subscribe(results.Add);
        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        scheduler.AdvanceBy(TimeSpan.FromMilliseconds(WithinIdleWindowMilliseconds).Ticks);
        subject.OnNext(SampleValue3);
        scheduler.AdvanceBy(TimeSpan.FromMilliseconds(PastIdleWindowMilliseconds).Ticks); // Wait for idle period
        await Assert.That(results).Count().IsEqualTo(1);
        await Assert.That(results[0]).IsCollectionEqualTo([1, SampleValue2, SampleValue3]);
    }

    /// <summary>Tests BufferUntilIdle and BufferUntilInactive flush buffered items when the source errors or completes, then forward that terminal.</summary>
    /// <param name="inactive">Whether to use BufferUntilInactive rather than BufferUntilIdle.</param>
    /// <param name="fails">Whether the source errors rather than completes.</param>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task WhenBufferWithSchedulerSourceTerminates_ThenFlushesAndForwardsTerminal(bool inactive, bool fails)
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<IList<int>> results = [];
        Exception? observedError = null;
        var completed = false;
        var window = TimeSpan.FromTicks(SchedulerWindowTicks);
        _ = (inactive ? subject.BufferUntilInactive(window, scheduler) : subject.BufferUntilIdle(window, scheduler))
            .Subscribe(results.Add, ex => observedError = ex, () => completed = true);
        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        if (fails)
        {
            subject.OnError(new InvalidOperationException("test error"));
        }
        else
        {
            subject.OnCompleted();
        }

        using (Assert.Multiple())
        {
            await Assert.That(results).Count().IsEqualTo(1);
            await Assert.That(results[0]).IsCollectionEqualTo([1, SampleValue2]);
            await Assert.That(observedError is not null).IsEqualTo(fails);
            await Assert.That(completed).IsEqualTo(!fails);
        }
    }

    /// <summary>Tests BufferUntilIdle without scheduler uses the Publish+Buffer+Throttle path.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilIdleCalledWithoutScheduler_ThenBuffersUntilIdle()
    {
        const int IdleWindowMilliseconds = 100;
        Subject<int> subject = new();
        List<IList<int>> results = [];
        _ = subject.BufferUntilIdle(TimeSpan.FromMilliseconds(IdleWindowMilliseconds)).Subscribe(results.Add);
        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        subject.OnNext(SampleValue3);
        subject.OnCompleted();
        await Assert.That(results).Count().IsGreaterThanOrEqualTo(1);
    }

    /// <summary>Tests BufferUntilInactive buffers items and flushes after inactivity period.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilInactive_ThenBuffersAndFlushesOnInactivity()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<IList<int>> results = [];
        _ = subject.BufferUntilInactive(TimeSpan.FromTicks(SchedulerWindowTicks), scheduler).Subscribe(results.Add);
        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        scheduler.AdvanceBy(SchedulerHalfWindowTicks);
        subject.OnNext(SampleValue3);
        scheduler.AdvanceBy(SchedulerAdvancePastWindowTicks);
        await Assert.That(results).Count().IsEqualTo(1);
        await Assert.That(results[0]).IsCollectionEqualTo([1, SampleValue2, SampleValue3]);
    }

    /// <summary>Tests Conflate non-throttled path emits immediately when update period has passed.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenConflateNonThrottledPath_ThenEmitsImmediately()
    {
        VirtualClock scheduler = new();
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        _ = subject.Conflate(TimeSpan.FromTicks(SchedulerWindowTicks), scheduler).Subscribe(
            results.Add,
            static _ => { },
            () => completed = true);

        // Emit first value - goes through non-throttled path (line 353)
        subject.OnNext(1);
        scheduler.AdvanceBy(1);

        // Advance past the minimum update period
        scheduler.AdvanceBy(SettleDelayMilliseconds);

        // Emit second value - also non-throttled since enough time passed
        subject.OnNext(SampleValue2);
        scheduler.AdvanceBy(1);

        // Complete with no scheduled update pending (line 372)
        subject.OnCompleted();
        scheduler.AdvanceBy(1);
        await Assert.That(results).IsCollectionEqualTo([1, SampleValue2]);
        await Assert.That(completed).IsTrue();
    }
}
