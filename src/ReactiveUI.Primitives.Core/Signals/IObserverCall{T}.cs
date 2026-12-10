// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Signals;

/// <summary>One notification to deliver to each observer in a set.</summary>
/// <typeparam name="T">The element type.</typeparam>
/// <remarks>Implemented by record structs, so a generic fan-out specializes per notification without allocating.</remarks>
internal interface IObserverCall<T>
{
    /// <summary>Delivers the notification to <paramref name="observer"/>.</summary>
    /// <param name="observer">The observer to notify.</param>
    void Invoke(IObserver<T> observer);
}
