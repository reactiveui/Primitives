// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Disposables;

/// <summary>Counts how many times it is disposed, and can run a callback when the count reaches a target.</summary>
/// <remarks>
/// Hand one instance to several owners that each dispose it once, and use the target callback to act when all of
/// them have finished.
/// </remarks>
[System.Diagnostics.DebuggerDisplay("CountingDisposable: DisposeCount = {DisposeCount}")]
public sealed class CountingDisposable : IsDisposed
{
    /// <summary>The count that runs the callback, or zero when there is none.</summary>
    private readonly int _target;

    /// <summary>The callback run when the count reaches the target, or <see langword="null"/> when there is none.</summary>
    private readonly Action? _onTargetReached;

    /// <summary>The number of disposals so far.</summary>
    private int _count;

    /// <summary>Initializes a new instance of the <see cref="CountingDisposable"/> class that only counts.</summary>
    public CountingDisposable()
    {
    }

    /// <summary>Initializes a new instance of the <see cref="CountingDisposable"/> class.</summary>
    /// <param name="target">The disposal count that runs <paramref name="onTargetReached"/>; must be at least 1.</param>
    /// <param name="onTargetReached">Runs once, on the thread whose disposal reaches <paramref name="target"/>.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="target"/> is less than 1.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="onTargetReached"/> is <see langword="null"/>.</exception>
    public CountingDisposable(int target, Action onTargetReached)
    {
        _target = target >= 1 ? target : throw new ArgumentOutOfRangeException(nameof(target), target, "The target must be at least 1.");
        _onTargetReached = onTargetReached ?? throw new ArgumentNullException(nameof(onTargetReached));
    }

    /// <summary>Gets the number of times this instance has been disposed.</summary>
    public int DisposeCount => Volatile.Read(ref _count);

    /// <summary>Gets a value indicating whether this instance has been disposed at least once.</summary>
    public bool IsDisposed => DisposeCount > 0;

    /// <summary>Counts one disposal, running the target callback when this disposal reaches the target.</summary>
    public void Dispose()
    {
        // Without a target, _target is zero and a count of at least 1 never equals it, so the callback is never null here.
        if (Interlocked.Increment(ref _count) != _target)
        {
            return;
        }

        _onTargetReached!();
    }
}
