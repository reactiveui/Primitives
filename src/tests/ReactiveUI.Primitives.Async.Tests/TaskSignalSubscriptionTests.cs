// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests for <see cref="TaskSignalSubscription{T}"/> lifecycle and disposal behavior.</summary>
public sealed class TaskSignalSubscriptionTests
{
    /// <summary>Verifies that a resumed notification can dispose its own task subscription.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WhenDisposedReentrantlyAfterNotificationResumes_ThenCompletes()
    {
        TaskSignalSubscription<int>? subscription = null;
        TaskCompletionSource subscriptionReady = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        ReentrantDisposingObserver observer = new(async () =>
        {
            await subscriptionReady.Task.ConfigureAwait(false);
            await subscription!.DisposeAsync().ConfigureAwait(false);
            disposed.SetResult();
        });

        subscription = TaskSignalSubscription.StartNew(
            static async (obs, ct) => await obs.OnNextAsync(1, ct).ConfigureAwait(false),
            observer);
        subscriptionReady.SetResult();

        await disposed.Task;
    }

    /// <summary>Verifies task-signal completion failures are routed through the unhandled exception hook.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TaskSignalSubscriptionCompleteWithFailureReportsThrownCompletion()
    {
        using UnhandledExceptionCapture unhandled = new();
        InvalidOperationException expected = new("task-signal-completion");
        ThrowingCompletionWitness observer = new(expected);
        await TaskSignalState.CompleteWithFailureAsync(observer, new InvalidOperationException("source"))
            .ConfigureAwait(false);
        var reported = await unhandled.WaitForAsync(expected.Message).ConfigureAwait(false);
        await Assert.That(reported).IsSameReferenceAs(expected);
    }

    /// <summary>Observer that runs a supplied callback from its OnNext notification.</summary>
    /// <param name="onNext">The callback invoked from OnNext.</param>
    private sealed class ReentrantDisposingObserver(Func<ValueTask> onNext) : IObserverAsync<int>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnNextAsync(int value, CancellationToken cancellationToken) => onNext();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken) => default;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnCompletedAsync(Result result) => default;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask DisposeAsync() => default;
    }

    /// <summary>Observer that throws when completion is delivered.</summary>
    /// <param name = "error">The exception to throw from completion.</param>
    private sealed class ThrowingCompletionWitness(Exception error) : IObserverAsync<int>
    {
        /// <inheritdoc/>
        /// <returns>A task representing the asynchronous operation.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask DisposeAsync() => default;

        /// <inheritdoc/>
        /// <returns>A task representing the asynchronous operation.</returns>
        public ValueTask OnCompletedAsync(Result result) => throw error;

        /// <inheritdoc/>
        /// <returns>A task representing the asynchronous operation.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken) => default;

        /// <inheritdoc/>
        /// <returns>A task representing the asynchronous operation.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask OnNextAsync(int value, CancellationToken cancellationToken) => default;
    }
}
