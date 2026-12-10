// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests the flat-map witnesses relaying resumable errors to their coordinator and finishing on failure.</summary>
public sealed class FlatMapWitnessTests
{
    /// <summary>How long a finish may take before the test treats it as hung.</summary>
    private static readonly TimeSpan FinishTimeout = TimeSpan.FromSeconds(10);

    /// <summary>The inner witness relays a resumable error to the coordinator's observer.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OnErrorResumeAsync_InnerWitness_RelaysToCoordinator()
    {
        List<Exception> errors = [];
        FlatMapCoordinator<int> coordinator = new(RecordErrors(errors));
        FlatMapWitness<int> witness = new(coordinator);
        Exception expected = new InvalidOperationException("inner resume");

        await witness.OnErrorResumeAsync(expected, CancellationToken.None);

        await Assert.That(errors).IsCollectionEqualTo([expected]);
    }

    /// <summary>The outer witness relays a resumable error to the coordinator's observer.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OnErrorResumeAsync_OuterWitness_RelaysToCoordinator()
    {
        List<Exception> errors = [];
        FlatMapCoordinator<int> coordinator = new(RecordErrors(errors));
        FlatMapWitness<int, int> witness = new(coordinator, SignalAsync.Return, null);
        Exception expected = new InvalidOperationException("outer resume");

        await witness.OnErrorResumeAsync(expected, CancellationToken.None);

        await Assert.That(errors).IsCollectionEqualTo([expected]);
    }

    /// <summary>
    /// A failure on either side finishes the flat map even when an inner source registers on the cancellation token,
    /// which makes the finish resume on another thread while the failing witness's own completion is still in flight.
    /// </summary>
    /// <param name="innerFails">Whether the inner source fails rather than the outer one.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OnCompletedAsync_FailureWithATokenWatchingInner_FinishesWithoutWaitingOnItself(bool innerFails)
    {
        SerialSignalAsync<int> outer = new();
        SerialSignalAsync<int> inner = new();
        TaskCompletionSource<Result> completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        CallbackWitnessAsync<int> observer = new(
            static (_, _) => default,
            static (_, _) => default,
            result =>
            {
                _ = completed.TrySetResult(result);
                return default;
            });
        InvalidOperationException failure = new("flat map failure");
        await using var subscription = await outer.SelectMany(_ => inner, static (x, y) => x + y)
            .SubscribeAsync(observer, CancellationToken.None);
        await outer.OnNextAsync(1, CancellationToken.None);

        await (innerFails ? inner : outer).OnCompletedAsync(Result.Failure(failure)).AsTask().WaitAsync(FinishTimeout);

        await Assert.That((await completed.Task.WaitAsync(FinishTimeout)).Exception).IsSameReferenceAs(failure);
    }

    /// <summary>Creates an observer that records resumable errors.</summary>
    /// <param name="errors">The list receiving the errors.</param>
    /// <returns>The recording observer.</returns>
    private static CallbackWitnessAsync<int> RecordErrors(List<Exception> errors) =>
        new(
            static (_, _) => default,
            (error, _) =>
            {
                errors.Add(error);
                return default;
            });
}
