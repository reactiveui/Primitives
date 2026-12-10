// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Observable that hands back the observer it was subscribed with and counts its own disposals.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
internal sealed class CapturingObservable<T> : IObservable<T>
{
    /// <summary>Gets the observer captured on subscription.</summary>
    internal IObserver<T>? Observer { get; private set; }

    /// <summary>Gets the number of times the subscription handed to the subscriber was disposed.</summary>
    internal int DisposeCount { get; private set; }

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        Observer = observer;
        return new ActionDisposable(() => DisposeCount++);
    }
}
