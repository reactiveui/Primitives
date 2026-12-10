// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks that a timed operator drops notifications its source sends after it has already ended.</summary>
internal static class LateNotificationAssertions
{
    /// <summary>Ticks to advance so any pending timer fires.</summary>
    private const int SettleTicks = 100;

    /// <summary>Checks that a value sent after completion is dropped, even once the operator's timer has run.</summary>
    /// <param name="build">Builds the operator over a source on a virtual clock.</param>
    /// <returns>A task representing the asynchronous check.</returns>
    internal static async Task NextAfterCompletedIsDroppedAsync(Func<IObservable<int>, VirtualClock, IObservable<int>> build)
    {
        VirtualClock clock = new();
        SyncDirectSource<int> source = new();
        List<int> values = [];
        var completed = false;
        using var subscription = build(source, clock).Subscribe(values.Add, () => completed = true);

        source.Observer.OnCompleted();
        clock.AdvanceBy(SettleTicks);
        source.Observer.OnNext(1);
        clock.AdvanceBy(SettleTicks);

        await Assert.That(completed).IsTrue();
        await Assert.That(values).IsEmpty();
    }

    /// <summary>Checks that an error sent after completion is dropped.</summary>
    /// <param name="build">Builds the operator over a source on a virtual clock.</param>
    /// <returns>A task representing the asynchronous check.</returns>
    internal static async Task ErrorAfterCompletedIsDroppedAsync(Func<IObservable<int>, VirtualClock, IObservable<int>> build)
    {
        SyncDirectSource<int> source = new();
        Exception? caught = null;
        var completed = false;
        using var subscription = build(source, new()).Subscribe(static _ => { }, ex => caught = ex, () => completed = true);

        source.Observer.OnCompleted();
        source.Observer.OnError(new InvalidOperationException("late"));

        await Assert.That(completed).IsTrue();
        await Assert.That(caught).IsNull();
    }

    /// <summary>Checks that a completion sent after an error is dropped.</summary>
    /// <param name="build">Builds the operator over a source on a virtual clock.</param>
    /// <returns>A task representing the asynchronous check.</returns>
    internal static async Task CompletedAfterErrorIsDroppedAsync(Func<IObservable<int>, VirtualClock, IObservable<int>> build)
    {
        SyncDirectSource<int> source = new();
        Exception? caught = null;
        var completed = false;
        InvalidOperationException expected = new("first");
        using var subscription = build(source, new()).Subscribe(static _ => { }, ex => caught = ex, () => completed = true);

        source.Observer.OnError(expected);
        source.Observer.OnCompleted();

        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(completed).IsFalse();
    }
}
