// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Immutable;
using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Async.Signals;

/// <summary>Delivers one asynchronous notification to every observer in a set, starting them all before waiting.</summary>
internal static class AsyncObserverCalls
{
    /// <summary>Starts <paramref name="call"/> on every observer and waits for all of them.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <typeparam name="TCall">The notification.</typeparam>
    /// <param name="observers">The observers to notify.</param>
    /// <param name="call">The notification to deliver.</param>
    /// <returns>A task that completes once every observer has processed the notification.</returns>
    internal static ValueTask DeliverConcurrently<T, TCall>(ImmutableArray<IObserverAsync<T>> observers, TCall call)
        where TCall : struct, IAsyncObserverCall<T>
    {
        var count = observers.Length;
        if (count == 0)
        {
            return default;
        }

        if (count == 1)
        {
            return call.Invoke(observers[0]);
        }

        for (var i = 0; i < count; i++)
        {
            var vt = call.Invoke(observers[i]);
            if (vt.IsCompletedSuccessfully)
            {
                continue;
            }

            // Once one observer is still running, the rest start at once and the caller waits for all of them.
            var tasks = new Task[count - i];
            tasks[0] = vt.AsTask();
            for (var j = i + 1; j < count; j++)
            {
                tasks[j - i] = call.Invoke(observers[j]).AsTask();
            }

            return new(Task.WhenAll(tasks));
        }

        return default;
    }

    /// <summary>Delivers a value.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="Value">The value.</param>
    /// <param name="CancellationToken">The token passed to each observer.</param>
    internal readonly record struct Next<T>(T Value, CancellationToken CancellationToken) : IAsyncObserverCall<T>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask Invoke(IObserverAsync<T> observer) => observer.OnNextAsync(Value, CancellationToken);
    }

    /// <summary>Delivers a non-terminal error.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="Exception">The error.</param>
    /// <param name="CancellationToken">The token passed to each observer.</param>
    internal readonly record struct ErrorResume<T>(Exception Exception, CancellationToken CancellationToken) : IAsyncObserverCall<T>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask Invoke(IObserverAsync<T> observer) => observer.OnErrorResumeAsync(Exception, CancellationToken);
    }

    /// <summary>Delivers the terminal result.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="Result">The terminal result.</param>
    internal readonly record struct Completed<T>(Result Result) : IAsyncObserverCall<T>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask Invoke(IObserverAsync<T> observer) => observer.OnCompletedAsync(Result);
    }
}
