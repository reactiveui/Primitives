// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
using ReactiveUI.Primitives.Reactive.Internal;

namespace ReactiveUI.Primitives.Reactive.Advanced;
#else
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Advanced;
#endif

/// <summary>Signal that delivers source notifications one at a time without holding a lock while the observer runs.</summary>
/// <typeparam name="T">The value type.</typeparam>
[System.Diagnostics.DebuggerDisplay("SerializeSignal: Source = {_source}")]
public sealed class SerializeSignal<T> : IObservable<T>
{
    /// <summary>The source observable.</summary>
    private readonly IObservable<T> _source;

    /// <summary>The most values that may wait behind a running delivery.</summary>
    private readonly int _maxPending;

    /// <summary>Initializes a new instance of the <see cref="SerializeSignal{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <exception cref="ArgumentNullException"><paramref name="source"/> is <see langword="null"/>.</exception>
    /// <remarks>At most 65,536 values may wait behind a running delivery; one more ends the sequence with an error.</remarks>
    public SerializeSignal(IObservable<T> source)
        : this(source, PendingLimits.DefaultMaxPending)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SerializeSignal{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="maxPending">
    /// The most values that may wait behind a running delivery, or <see langword="null"/> for no limit. One more value
    /// ends the sequence with an <see cref="InvalidOperationException"/>.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="source"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
    public SerializeSignal(IObservable<T> source, int? maxPending)
    {
        ArgumentExceptionHelper.ThrowIfNull(source);
        _source = source;
        _maxPending = PendingLimits.Resolve(maxPending, nameof(maxPending));
    }

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        ArgumentExceptionHelper.ThrowIfNull(observer);

        SerializeWitness<T> sink = new(observer, _maxPending);
        sink.SetSubscription(_source.Subscribe(sink));
        return sink;
    }
}
