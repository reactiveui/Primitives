// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Disposables;

/// <summary>Holds a disposable that can be assigned once.</summary>
/// <remarks>Repeated assignment throws InvalidOperationException; an assignment after disposal is disposed immediately.</remarks>
[System.Diagnostics.DebuggerDisplay("OnceDisposable: IsDisposed = {IsDisposed}")]
public sealed class OnceDisposable : IsDisposed
{
    /// <summary>Sentinel value indicating the object has been disposed.</summary>
    private static readonly IDisposable DisposedSentinel = DisposedMarker.Instance;

    /// <summary>The current inner disposable.</summary>
    private IDisposable? _current;

    /// <summary>Gets a value indicating whether a disposable has been assigned.</summary>
    public bool IsAssigned => Volatile.Read(ref _current) is not null;

    /// <summary>Gets a value indicating whether this instance has been disposed.</summary>
    public bool IsDisposed => ReferenceEquals(Volatile.Read(ref _current), DisposedSentinel);

    /// <summary>Gets or sets the inner disposable, throwing on repeated assignment.</summary>
    public IDisposable? Disposable
    {
        get
        {
            var current = Volatile.Read(ref _current);
            return ReferenceEquals(current, DisposedSentinel) ? null : current;
        }

        set
        {
            var previous = Interlocked.CompareExchange(ref _current, value, null);
            if (previous is null)
            {
                return;
            }

            if (ReferenceEquals(previous, DisposedSentinel))
            {
                value?.Dispose();
                return;
            }

            throw new InvalidOperationException("Disposable already assigned.");
        }
    }

    /// <inheritdoc/>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public void Dispose() => Interlocked.Exchange(ref _current, DisposedSentinel)?.Dispose();
}
