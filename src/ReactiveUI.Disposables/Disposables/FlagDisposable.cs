// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Disposables;

/// <summary>A disposable that exposes its disposed state as a boolean flag.</summary>
/// <seealso cref="Disposables.IsDisposed" />
[System.Diagnostics.DebuggerDisplay("FlagDisposable: {DebuggerDisplay,nq}")]
public sealed class FlagDisposable : IsDisposed
{
    /// <summary>Disposed latch; 0 when alive, 1 once disposed.</summary>
    private int _isDisposed;

    /// <summary>Gets a value indicating whether this instance is disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;

    /// <summary>Gets the debugger display text.</summary>
    [System.Diagnostics.DebuggerBrowsable(System.Diagnostics.DebuggerBrowsableState.Never)]
    private string? DebuggerDisplay => ToString();

    /// <summary>Latches the disposed flag; repeated calls have no further effect.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose() => Interlocked.Exchange(ref _isDisposed, 1);
}
