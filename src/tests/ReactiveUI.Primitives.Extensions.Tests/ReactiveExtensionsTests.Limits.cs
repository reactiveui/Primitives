// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;

namespace ReactiveUI.Primitives.Extensions.Tests;

/// <summary>Tests the overloads that take a queue limit, where <see langword="null"/> removes the limit.</summary>
public partial class ReactiveExtensionsTests
{
    /// <summary>More values than the default limit would hold in a test, kept small so the test stays fast.</summary>
    private const int QueuedValueCount = 64;

    /// <summary>Verifies SubscribeSynchronous with no limit keeps every value queued behind a parked handler.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeSynchronousLimitIsNull_ThenEveryQueuedValueIsHandled()
    {
        using Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> handled = [];
        using var subscription = subject.SubscribeSynchronous(
            async value =>
            {
                handled.Add(value);
                await gate.Task.ConfigureAwait(false);
            },
            static _ => { },
            () => completed.TrySetResult(),
            null);

        for (var value = 0; value < QueuedValueCount; value++)
        {
            subject.OnNext(value);
        }

        subject.OnCompleted();
        gate.SetResult();
        await completed.Task;

        await Assert.That(handled.SequenceEqual(Enumerable.Range(0, QueuedValueCount))).IsTrue();
    }

    /// <summary>Verifies an overflow with no error handler releases the source without throwing.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSubscribeSynchronousOverflowsWithoutErrorHandler_ThenReleasesTheSource()
    {
        using Subject<int> subject = new();
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscription = subject.SubscribeSynchronous(async _ => await gate.Task.ConfigureAwait(false), null, null, 1);

        // The first value parks the handler, the second fills the one queue slot, and the third overflows.
        subject.OnNext(1);
        subject.OnNext(SampleValue2);
        subject.OnNext(SampleValue3);
        gate.SetResult();

        await Assert.That(subject.HasObservers).IsFalse();
    }

    /// <summary>Verifies a null sequencer falls back to the default one and the batch limit still applies.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBufferUntilIdleSequencerIsNull_ThenUsesTheDefault()
    {
        using Subject<int> subject = new();
        Exception? caught = null;
        using var subscription = subject.BufferUntilIdle(TimeSpan.FromDays(1), null, 1).Subscribe(static _ => { }, ex => caught = ex);

        subject.OnNext(1);
        subject.OnNext(SampleValue2);

        await Assert.That(caught).IsTypeOf<InvalidOperationException>();
    }

    /// <summary>Verifies both SelectAsync limit overloads project every value in order.</summary>
    /// <param name="withToken">Whether to use the overload whose selector takes a cancellation token.</param>
    /// <param name="limitless">Whether to pass <see langword="null"/> rather than a limit large enough for the input.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task WhenSelectAsyncHasALimitOverload_ThenProjectsEveryValueInOrder(bool withToken, bool limitless)
    {
        int? limit = limitless ? null : QueuedValueCount;
        var source = Enumerable.Range(0, QueuedValueCount).ToObservable();
        var projected = withToken
            ? source.SelectAsync(static async (value, _) => await DoubleAfterYieldAsync(value), limit)
            : source.SelectAsync(static async value => await DoubleAfterYieldAsync(value), limit);
        TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<int> results = [];

        using var subscription = projected.Subscribe(results.Add, () => completed.TrySetResult());
        await completed.Task;

        await Assert.That(results.SequenceEqual(Enumerable.Range(0, QueuedValueCount).Select(static value => value * SampleValue2))).IsTrue();
    }

    /// <summary>Doubles a value after yielding, so projections finish asynchronously and later values queue.</summary>
    /// <param name="value">The value to double.</param>
    /// <returns>The doubled value.</returns>
    private static async Task<int> DoubleAfterYieldAsync(int value)
    {
        await Task.Yield();
        return value * SampleValue2;
    }
}
