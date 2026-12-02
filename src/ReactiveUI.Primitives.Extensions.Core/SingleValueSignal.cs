// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Extensions;

/// <summary>Emits one cached value to each subscriber and completes, both inside <c>Subscribe</c>; the Rx spelling is <c>Observable.Return</c>.</summary>
/// <typeparam name="T">The element type.</typeparam>
/// <param name="value">The value emitted to every subscriber.</param>
public sealed class SingleValueSignal<T>(T value) : IObservable<T>
{
    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        ArgumentExceptionHelper.ThrowIfNull(observer);
        observer.OnNext(value);
        observer.OnCompleted();
        return EmptyDisposable.Instance;
    }
}
