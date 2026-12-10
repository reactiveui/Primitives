// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Tests for <c>WaitUntilObservable</c> - covers the after-terminal guards
/// on <c>OnNext</c>, <c>OnError</c>, and <c>OnCompleted</c> that fire only when an
/// upstream pushes events past its own completion.</summary>
public class WaitUntilObservableTests
{
    /// <summary>Message used for synthesised source exceptions across the error-propagation tests.</summary>
    private const string SourceErrorMessage = "source error";

    /// <summary>Sample value 1 used by the predicate-walk tests.</summary>
    private const int Sample1 = 1;

    /// <summary>Sample value 2 used by the predicate-walk tests.</summary>
    private const int Sample2 = 2;

    /// <summary>Match threshold large enough that no Sample value satisfies the predicate.</summary>
    private const int NoMatchThreshold = 100;

    /// <summary>Value that does satisfy <see cref = "NoMatchThreshold"/> so the dispose test can confirm nothing is delivered after disposal.</summary>
    private const int MatchValue = 500;

    /// <summary>Verifies that an <c>OnNext</c> arriving after the predicate has already fired and completed the sequence is silently dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnNextAfterCompleted_ThenDropped()
    {
        const int Match = 1;
        SyncDirectSource<int> source = new();
        List<int> values = [];
        var completedCount = 0;
        using var sub = source.WaitUntil(static x => x == Match).Subscribe(values.Add, () => completedCount++);
        source.Observer.OnNext(Match);
        source.Observer.OnNext(Match);
        source.Observer.OnCompleted();
        await Assert.That(completedCount).IsEqualTo(1);
        await Assert.That(values).IsCollectionEqualTo([Match]);
    }

    /// <summary>Verifies that an <c>OnError</c> arriving after the predicate has fired is silently dropped via the <c>_done</c> guard.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnErrorAfterCompleted_ThenDropped()
    {
        const int Match = 1;
        SyncDirectSource<int> source = new();
        Exception? caught = null;
        var completedCount = 0;
        using var sub = source.WaitUntil(static x => x == Match).Subscribe(
            static _ => { },
            ex => caught = ex,
            () => completedCount++);
        source.Observer.OnNext(Match);
        source.Observer.OnError(new InvalidOperationException("late"));
        await Assert.That(completedCount).IsEqualTo(1);
        await Assert.That(caught).IsNull();
    }

    /// <summary>Verifies that a duplicate <c>OnCompleted</c> after an error is silently dropped.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnCompletedAfterError_ThenDropped()
    {
        SyncDirectSource<int> source = new();
        Exception? caught = null;
        var completedCount = 0;
        InvalidOperationException expected = new("first");
        using var sub = source.WaitUntil(static _ => false).Subscribe(
            static _ => { },
            ex => caught = ex,
            () => completedCount++);
        source.Observer.OnError(expected);
        source.Observer.OnCompleted();
        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(completedCount).IsEqualTo(0);
    }

    /// <summary>Verifies an observer that marshals to another thread which completes the source does not deadlock the matched value.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenObserverMarshalsCompletionDuringMatch_ThenNoDeadlock() =>
        SerializedDeliveryAssertions.ObserverMarshallingCompletionDoesNotDeadlock<int>(
            static (source, observer) => source.WaitUntil(static value => value == 1).Subscribe(observer),
            static observer => observer.OnNext(1));

    /// <summary>Verifies <c>WaitUntil</c> forwards source errors when no match has occurred yet.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenWaitUntilSourceErrors_ThenForwardsError()
    {
        Subject<int> subject = new();
        Exception? caught = null;
        InvalidOperationException expected = new(SourceErrorMessage);
        using var sub = subject.WaitUntil(static x => x > NoMatchThreshold).Subscribe(
            static _ => { },
            ex => caught = ex);
        subject.OnNext(Sample1);
        subject.OnError(expected);
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies <c>WaitUntil</c> completes if the source completes before any element matches.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenWaitUntilSourceCompletesWithoutMatch_ThenCompletesWithoutValue()
    {
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        using var sub = subject.WaitUntil(static x => x > NoMatchThreshold)
            .Subscribe(results.Add, () => completed = true);
        subject.OnNext(Sample1);
        subject.OnNext(Sample2);
        subject.OnCompleted();
        await Assert.That(results).IsEmpty();
        await Assert.That(completed).IsTrue();
    }

    /// <summary>Verifies that a throwing predicate is surfaced as an OnError and stops further deliveries.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenWaitUntilPredicateThrows_ThenForwardsError() =>
        SelectorFaultAssertions.ThrowingPredicateForwardsErrorAsync(static (source, predicate) => source.WaitUntil(predicate));

    /// <summary>Verifies that disposing a WaitUntil subscription before a match stops downstream emissions.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenWaitUntilDisposedBeforeMatch_ThenNoDownstreamEmission()
    {
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        var sub = subject.WaitUntil(static x => x > NoMatchThreshold).Subscribe(results.Add, () => completed = true);
        sub.Dispose();
        subject.OnNext(MatchValue);
        await Assert.That(results).IsEmpty();
        await Assert.That(completed).IsFalse();
    }
}
