// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Async.Signals;

/// <summary>One asynchronous notification to deliver to each observer in a set.</summary>
/// <typeparam name="T">The element type.</typeparam>
/// <remarks>Implemented by record structs, so a generic fan-out specializes per notification without allocating.</remarks>
internal interface IAsyncObserverCall<T>
{
    /// <summary>Delivers the notification to <paramref name="observer"/>.</summary>
    /// <param name="observer">The observer to notify.</param>
    /// <returns>A task that completes when the observer has processed the notification.</returns>
    ValueTask Invoke(IObserverAsync<T> observer);
}
