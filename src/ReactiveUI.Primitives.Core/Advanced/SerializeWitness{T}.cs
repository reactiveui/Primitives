// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Extensions;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Advanced;

/// <summary>Forwards source notifications to one observer one at a time without holding a lock while it runs, and owns the upstream subscription.</summary>
/// <typeparam name="T">The value type.</typeparam>
/// <remarks>
/// A notification that arrives while another thread is delivering is queued and delivered in arrival order by that
/// thread, so a producer never blocks on the observer. The first terminal notification wins, and one queued before
/// disposal is still delivered. Disposal drops queued values and refuses new ones. The queue's size is limited, by
/// default to 65,536 values.
/// </remarks>
[System.Diagnostics.DebuggerDisplay("SerializeWitness: {_delivery}")]
public sealed class SerializeWitness<T> : IObserver<T>, IDisposable
{
    /// <summary>The downstream observer.</summary>
    private readonly IObserver<T> _observer;

    /// <summary>The most values that may wait behind a running delivery.</summary>
    private readonly int _maxPending;

    /// <summary>Serializes downstream deliveries.</summary>
    private SerializedDelivery<T> _delivery = new();

    /// <summary>The upstream subscription.</summary>
    private IDisposable? _subscription;

    /// <summary>Non-zero after disposal.</summary>
    private int _disposed;

    /// <summary>Initializes a new instance of the <see cref="SerializeWitness{T}"/> class.</summary>
    /// <param name="observer">The downstream observer.</param>
    /// <exception cref="ArgumentNullException"><paramref name="observer"/> is <see langword="null"/>.</exception>
    /// <remarks>At most 65,536 values may wait behind a running delivery; one more ends the sequence with an error.</remarks>
    public SerializeWitness(IObserver<T> observer)
        : this(observer, PendingLimits.DefaultMaxPending)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SerializeWitness{T}"/> class.</summary>
    /// <param name="observer">The downstream observer.</param>
    /// <param name="maxPending">
    /// The most values that may wait behind a running delivery, or <see langword="null"/> for no limit. One more value
    /// ends the sequence with an <see cref="InvalidOperationException"/> and releases the upstream subscription.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="observer"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
    public SerializeWitness(IObserver<T> observer, int? maxPending)
    {
        ArgumentExceptionHelper.ThrowIfNull(observer);
        _observer = observer;
        _maxPending = PendingLimits.Resolve(maxPending, nameof(maxPending));
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnNext(T value)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        if (_delivery.TryOnNext(_observer, value, new PendingDrain(this), _maxPending))
        {
            return;
        }

        _delivery.OnError(PendingLimits.Overflow(_maxPending), new PendingDrain(this));
        SinkSubscription.Dispose(ref _subscription);
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnError(Exception error) => _delivery.OnError(error, new PendingDrain(this));

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnCompleted() => _delivery.OnCompleted(new PendingDrain(this));

    /// <summary>Assigns the upstream subscription, disposing it at once when this witness has been disposed.</summary>
    /// <param name="subscription">The upstream subscription.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void SetSubscription(IDisposable subscription) => SinkSubscription.Set(ref _subscription, subscription);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose()
    {
        Volatile.Write(ref _disposed, 1);

        // Queued values would otherwise stay referenced and reach the observer after disposal.
        _delivery.DropQueuedValues();
        SinkSubscription.Dispose(ref _subscription);
    }

    /// <summary>Drains this witness's queued notifications for the delivery gate.</summary>
    /// <param name="Owner">The witness.</param>
    private readonly record struct PendingDrain(SerializeWitness<T> Owner) : IDrainTarget
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Drain() => _ = Owner._delivery.DrainTo(Owner._observer);
    }
}
