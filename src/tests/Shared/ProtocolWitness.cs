// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>Records an observer's notifications and every break of the observer rules.</summary>
/// <typeparam name="T">The element type.</typeparam>
internal sealed class ProtocolWitness<T> : IObserver<T>
{
    /// <summary>Whether the subscription has been disposed.</summary>
    private bool _disposed;

    /// <summary>Gets the number of values received.</summary>
    public int Values { get; private set; }

    /// <summary>Gets the number of terminal notifications received.</summary>
    public int Terminals { get; private set; }

    /// <summary>Gets a value indicating whether a value arrived after a terminal notification or after disposal.</summary>
    public bool BrokeTheRules { get; private set; }

    /// <summary>Gets a value indicating whether the observer followed the rules: no value after the end, at most one end.</summary>
    public bool FollowedTheRules => !BrokeTheRules && Terminals <= 1;

    /// <inheritdoc/>
    public void OnNext(T value)
    {
        BrokeTheRules |= Terminals > 0 || _disposed;
        Values++;
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnError(Exception error) => End();

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnCompleted() => End();

    /// <summary>Records that the subscription was disposed, after which nothing may arrive.</summary>
    internal void MarkDisposed() => _disposed = true;

    /// <summary>Records a terminal notification, which must not follow another or disposal.</summary>
    private void End()
    {
        BrokeTheRules |= _disposed;
        Terminals++;
    }
}
