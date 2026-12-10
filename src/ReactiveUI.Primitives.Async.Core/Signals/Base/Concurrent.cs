// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Immutable;
using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Async.Signals;

/// <summary>Provides helper methods for forwarding asynchronous observer notifications concurrently to multiple observers.</summary>
/// <remarks>All observers start concurrently; the returned task waits for every observer. Empty collections complete synchronously, and failures follow Task.WhenAll semantics.</remarks>
public static class Concurrent
{
    /// <summary>Forwards a value to every observer without waiting for any one of them to finish first.</summary>
    /// <typeparam name="T">The type of the value to forward to the observers.</typeparam>
    /// <param name="observers">The observers to notify.</param>
    /// <param name="value">The value to forward to each observer.</param>
    /// <param name="cancellationToken">A token passed to each observer's notification.</param>
    /// <returns>A task that completes once every observer has processed the value.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ValueTask ForwardOnNextConcurrently<T>(
        ImmutableArray<IObserverAsync<T>> observers,
        T value,
        CancellationToken cancellationToken) =>
        AsyncObserverCalls.DeliverConcurrently<T, AsyncObserverCalls.Next<T>>(observers, new(value, cancellationToken));

    /// <summary>Forwards a non-terminal error to every observer without waiting for any one of them to finish first.</summary>
    /// <typeparam name="T">The type of the elements observed by the observers.</typeparam>
    /// <param name="observers">The observers to notify.</param>
    /// <param name="error">The exception representing the error to forward to each observer. Cannot be null.</param>
    /// <param name="cancellationToken">A token passed to each observer's notification.</param>
    /// <returns>A task that completes once every observer has processed the error.</returns>
    /// <remarks>Cancellation is forwarded to each observer; it does not prevent other observers from being called.</remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ValueTask ForwardOnErrorResumeConcurrently<T>(
        ImmutableArray<IObserverAsync<T>> observers,
        Exception error,
        CancellationToken cancellationToken) =>
        AsyncObserverCalls.DeliverConcurrently<T, AsyncObserverCalls.ErrorResume<T>>(observers, new(error, cancellationToken));

    /// <summary>Forwards the terminal result to every observer without waiting for any one of them to finish first.</summary>
    /// <typeparam name="T">The type of the elements observed by the observers.</typeparam>
    /// <param name="observers">The observers to notify.</param>
    /// <param name="result">The terminal result to forward to each observer.</param>
    /// <returns>A task that completes once every observer has processed the completion.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ValueTask ForwardOnCompletedConcurrently<T>(
        ImmutableArray<IObserverAsync<T>> observers,
        Result result) =>
        AsyncObserverCalls.DeliverConcurrently<T, AsyncObserverCalls.Completed<T>>(observers, new(result));
}
