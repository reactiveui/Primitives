// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive;
using System.Reactive.Subjects;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Extensions.Operators;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Tests sequential projection completion, errors, and disposal during projection.</summary>
public partial class SelectAsyncSequentialObservableTests
{
    /// <summary>Synthetic error message attached to a failing selector.</summary>
    private const string SelectorErrorMessage = "selector failed";

    /// <summary>Synthetic error message attached to source errors.</summary>
    private const string SourceErrorMessage = "source error";

    /// <summary>Verifies that <c>SelectAsyncSequential</c> forwards selector exceptions and stops draining the queue afterwards.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSelectAsyncSequentialSelectorThrows_ThenForwardsErrorAndStops()
    {
        const int First = 1;
        const int Second = 2;
        Subject<int> subject = new();
        TaskCompletionSource<Exception> faulted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> results = [];
        InvalidOperationException expected = new(SelectorErrorMessage);
        using var sub = subject.SelectAsyncSequential(x => x == First ? Task.FromException<int>(expected) : Task.FromResult(x)).Subscribe(results.Add, ex => faulted.TrySetResult(ex));
        subject.OnNext(First);
        subject.OnNext(Second);
        var caught = await faulted.Task;
        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(results).IsEmpty();
    }

    /// <summary>Verifies one value past the pending limit sends an error and unsubscribes from the source.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenMoreValuesWaitThanTheLimit_ThenErrorsAndUnsubscribes()
    {
        const int First = 1;
        const int Queued = 2;
        const int Overflow = 3;
        Subject<int> subject = new();
        TaskCompletionSource<int> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> results = [];
        List<Exception> errors = [];
        using var sub = subject.SelectAsyncSequential(_ => gate.Task, 1).Subscribe(results.Add, errors.Add);

        subject.OnNext(First);
        subject.OnNext(Queued);
        subject.OnNext(Overflow);

        await Assert.That(errors.Count).IsEqualTo(1);
        await Assert.That(errors[0]).IsTypeOf<InvalidOperationException>();
        await Assert.That(subject.HasObservers).IsFalse();
        await Assert.That(results).IsEmpty();
    }

    /// <summary>Verifies a <see langword="null"/> limit projects every value that waited.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenLimitIsNull_ThenEveryWaitingValueIsProjected()
    {
        const int ValueCount = 5;
        Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> results = [];
        using var sub = subject.SelectAsyncSequential(
                async value =>
                {
                    await gate.Task.ConfigureAwait(false);
                    return value;
                },
                null)
            .Subscribe(results.Add, () => completed.TrySetResult());

        for (var i = 0; i < ValueCount; i++)
        {
            subject.OnNext(i);
        }

        subject.OnCompleted();
        gate.SetResult();
        await completed.Task;

        await Assert.That(results.Count).IsEqualTo(ValueCount);
    }

    /// <summary>Verifies a zero limit is rejected.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenLimitIsZero_ThenThrows()
    {
        Subject<int> subject = new();

        await Assert.That(() => subject.SelectAsyncSequential(Task.FromResult, 0))
            .ThrowsExactly<ArgumentOutOfRangeException>();
    }

    /// <summary>Verifies that <c>SelectAsyncSequential</c> forwards source errors.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSelectAsyncSequentialSourceErrors_ThenForwardsError()
    {
        Subject<int> subject = new();
        Exception? caught = null;
        InvalidOperationException expected = new(SourceErrorMessage);
        using var sub = subject.SelectAsyncSequential(Task.FromResult).Subscribe(
            static _ => { },
            ex => caught = ex);
        subject.OnError(expected);
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies that disposing the subscription mid-flight suppresses further emissions and completion.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSelectAsyncSequentialDisposedMidFlight_ThenSuppressesEmissionAndCompletion()
    {
        const int TriggerValue = 1;
        TaskCompletionSource<int> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> results = [];
        var completed = false;
        SelectAsyncSequentialObservable<int, int>.SelectAsyncSequentialSink sink = new(Observer.Create<int>(results.Add, () => completed = true), (_, _) => gate.Task, int.MaxValue);
        var processing = sink.OnNextAsync(TriggerValue);
        sink.Dispose();
        gate.SetResult(TriggerValue);
        await processing;
        sink.OnCompleted();
        await Assert.That(results).IsEmpty();
        await Assert.That(completed).IsFalse();
    }

    /// <summary>Verifies that completion arriving while a selector is in flight is forwarded after the in-flight selector finishes.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSelectAsyncSequentialCompletesWhileProcessing_ThenDeferredCompletion()
    {
        const int Value = 42;
        Subject<int> subject = new();
        TaskCompletionSource<bool> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> results = [];
        TaskCompletionSource<bool> completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sub = subject.SelectAsyncSequential(async x =>
        {
            await gate.Task.ConfigureAwait(false);
            return x;
        }).Subscribe(results.Add, () => completed.TrySetResult(true));
        subject.OnNext(Value);
        subject.OnCompleted();
        await Assert.That(completed.Task.IsCompleted).IsFalse();
        await Assert.That(results).IsEmpty();
        gate.SetResult(true);
        var done = await completed.Task;
        await Assert.That(done).IsTrue();
        await Assert.That(results).IsCollectionEqualTo([Value]);
    }

    /// <summary>Verifies that <c>OnError</c> and a duplicate <c>OnCompleted</c> arriving from
    /// the source after the sink has marked itself terminated are silently dropped via the
    /// <c>_done || _disposed</c> guard.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenEventsAfterTerminated_ThenDropped()
    {
        SyncDirectSource<int> source = new();
        List<int> values = [];
        Exception? caught = null;
        var completedCount = 0;
        using var sub = source.SelectAsyncSequential(Task.FromResult).Subscribe(values.Add, ex => caught = ex, () => completedCount++);
        source.Observer.OnCompleted();
        source.Observer.OnError(new InvalidOperationException("late"));
        source.Observer.OnCompleted();
        await Assert.That(completedCount).IsEqualTo(1);
        await Assert.That(caught).IsNull();
    }

    /// <summary>Verifies an observer that marshals to another thread which completes the source does not deadlock the projection delivery.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenObserverMarshalsCompletionDuringProjectionDelivery_ThenNoDeadlock() =>
        SerializedDeliveryAssertions.ObserverMarshallingCompletionDoesNotDeadlock<int>(
            static (source, observer) => source.SelectAsyncSequential(Task.FromResult).Subscribe(observer),
            static observer => observer.OnNext(1));

    /// <summary>Verifies a value arriving while a projection is running is queued and projected after it, in order.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSelectAsyncSequentialValueArrivesWhileProcessing_ThenProjectedAfterInOrder()
    {
        const int First = 1;
        const int Second = 2;
        TaskCompletionSource<int> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> results = [];
        SelectAsyncSequentialObservable<int, int>.SelectAsyncSequentialSink sink = new(
            Observer.Create<int>(results.Add),
            (value, _) => value == First ? gate.Task : Task.FromResult(value),
            int.MaxValue);

        var processing = sink.OnNextAsync(First);
        var queued = sink.OnNextAsync(Second);
        var queuedCompletedImmediately = queued.IsCompleted;
        gate.SetResult(First);
        await processing;

        await Assert.That(queuedCompletedImmediately).IsTrue();
        await Assert.That(results).IsCollectionEqualTo([First, Second]);
    }

    /// <summary>Verifies a faulted async selector disposes the upstream subscription.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenSelectorFaults_ThenDisposesUpstreamSubscription() =>
        SelectorFaultAssertions.FaultedSelectorDisposesUpstreamAsync(static (source, selector) => source.SelectAsyncSequential(selector));

    /// <summary>Verifies duplicate <c>Dispose</c>, <c>OnNextAsync</c> after disposal, and throwing downstream completion are handled cleanly.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenDisposedTwiceOrDownstreamOnCompletedThrows_ThenGuardsAndDisposes()
    {
        List<int> results = [];
        SelectAsyncSequentialObservable<int, int>.SelectAsyncSequentialSink sink = new(
            ReactiveUI.Primitives.Advanced.Witness.Create<int>(results.Add),
            static (value, _) => Task.FromResult(value),
            int.MaxValue);
        sink.Dispose();
        sink.Dispose();
        await sink.OnNextAsync(1);
        await Assert.That(results).IsEmpty();

        SyncDirectSource<int> source = new();
        InvalidOperationException expected = new("complete");
        using var sub = source.SelectAsyncSequential(Task.FromResult).Subscribe(
            ReactiveUI.Primitives.Advanced.Witness.Create<int>(static _ => { }, static _ => { }, () => throw expected));
        _ = Assert.Throws<InvalidOperationException>(() => source.Observer.OnCompleted());
        await Assert.That(source.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies a null task-only selector is accepted at construction and rejected when subscribing.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenTaskOnlySelectorIsNull_ThenSubscribeThrowsInvalidOperation()
    {
        using Subject<int> subject = new();
        SelectAsyncSequentialObservable<int, int> projection = new(subject, (Func<int, Task<int>>)null!);

        await Assert.That(() => projection.Subscribe(static _ => { })).ThrowsExactly<InvalidOperationException>();
    }
}
