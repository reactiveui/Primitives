// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks how an operator handles a selector or predicate callback that fails.</summary>
internal static class SelectorFaultAssertions
{
    /// <summary>Checks that a faulted selector task reaches the observer as an error and disposes the upstream subscription.</summary>
    /// <param name="select">Applies the operator to a source with the given selector.</param>
    /// <returns>A task representing the asynchronous check.</returns>
    internal static async Task FaultedSelectorDisposesUpstreamAsync(
        Func<IObservable<int>, Func<int, Task<int>>, IObservable<int>> select)
    {
        SyncDirectSource<int> source = new();
        TaskCompletionSource<Exception> faulted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        InvalidOperationException expected = new("selector failed");
        using var sub = select(source, _ => Task.FromException<int>(expected))
            .Subscribe(static _ => { }, ex => faulted.TrySetResult(ex));

        source.Observer.OnNext(1);

        var caught = await faulted.Task;
        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(source.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Checks that a throwing predicate reaches the observer as an error and the value is not delivered.</summary>
    /// <param name="filter">Applies the operator to a source with the given predicate.</param>
    /// <returns>A task representing the asynchronous check.</returns>
    internal static async Task ThrowingPredicateForwardsErrorAsync(
        Func<IObservable<int>, Func<int, bool>, IObservable<int>> filter)
    {
        Subject<int> subject = new();
        Exception? caught = null;
        List<int> results = [];
        InvalidOperationException expected = new("predicate failed");
        using var sub = filter(subject, _ => throw expected).Subscribe(results.Add, ex => caught = ex);
        subject.OnNext(1);
        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(results).IsEmpty();
    }
}
