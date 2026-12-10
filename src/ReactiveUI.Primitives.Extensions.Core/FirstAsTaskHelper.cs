// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Advanced;

namespace ReactiveUI.Primitives.Extensions;

/// <summary>Bridges the first value of an observable to a <see cref="Task{T}"/>, faulting on source error and on completion without a value.</summary>
public static class FirstAsTaskHelper
{
    /// <summary>Subscribes to <paramref name="source"/> and settles the returned task from its first notification, disposing the subscription at that point.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="source">The source observable.</param>
    /// <returns>A task that completes with the first value, faults on error, or faults on empty completion.</returns>
    public static Task<T> FirstAsTask<T>(IObservable<T> source)
    {
        ArgumentExceptionHelper.ThrowIfNull(source);
        FirstWitness<T> observer = new();
        observer.SetSubscription(source.Subscribe(observer));
        return observer.Task;
    }

    /// <summary>Observer that settles a task from the first notification it receives.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    private sealed class FirstWitness<T> : IObserver<T>
    {
        /// <summary>The task source settled by the first notification.</summary>
        private readonly TaskCompletionSource<T> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The source subscription, or the disposed sentinel once the first notification released it.</summary>
        private IDisposable? _subscription;

        /// <summary>Latches to <c>1</c> when the task is settled so later callbacks are no-ops.</summary>
        private int _settled;

        /// <summary>Gets the task settled by the first notification.</summary>
        public Task<T> Task => _completion.Task;

        /// <summary>Stores the source subscription, disposing it at once when a notification arrived during subscribe.</summary>
        /// <param name="subscription">The source subscription.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void SetSubscription(IDisposable subscription) => SinkSubscription.Set(ref _subscription, subscription);

        /// <inheritdoc/>
        public void OnNext(T value)
        {
            if (Interlocked.Exchange(ref _settled, 1) != 0)
            {
                return;
            }

            _ = _completion.TrySetResult(value);
            SinkSubscription.Dispose(ref _subscription);
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            if (Interlocked.Exchange(ref _settled, 1) != 0)
            {
                return;
            }

            _ = _completion.TrySetException(error);
            SinkSubscription.Dispose(ref _subscription);
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            if (Interlocked.Exchange(ref _settled, 1) != 0)
            {
                return;
            }

            _ = _completion.TrySetException(new InvalidOperationException("Sequence contains no elements."));
            SinkSubscription.Dispose(ref _subscription);
        }
    }
}
