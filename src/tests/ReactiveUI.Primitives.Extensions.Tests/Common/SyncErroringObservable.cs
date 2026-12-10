// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Disposables;

namespace ReactiveUI.Primitives.Extensions.Tests;

/// <summary>Observable that errors during <c>Subscribe</c> and exposes the handle it returned.</summary>
/// <typeparam name = "T">The element type.</typeparam>
/// <param name = "error">The exception to emit synchronously.</param>
[System.Diagnostics.CodeAnalysis.SuppressMessage(
    "Design",
    "SST2315:A type that owns a disposable should be disposable",
    Justification = "The operator under test owns disposal of the exposed handle; this double only hands it back.")]
internal sealed class SyncErroringObservable<T>(Exception error) : IObservable<T>
{
    /// <summary>Gets the subscription handle returned from the most recent subscribe.</summary>
    internal BooleanDisposable Subscription { get; } = new();

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        observer.OnError(error);
        return Subscription;
    }
}
