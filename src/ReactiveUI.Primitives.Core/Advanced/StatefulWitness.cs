// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Advanced;

/// <summary>Observer that forwards notifications to stateful delegates.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
/// <typeparam name="TState">The state type.</typeparam>
[System.Diagnostics.DebuggerDisplay("StatefulWitness: State = {_state}, OnError = {_onError}")]
public sealed class StatefulWitness<T, TState> : IObserver<T>
{
    /// <summary>Callback state.</summary>
    private readonly TState _state;

    /// <summary>Next notification callback.</summary>
    private readonly Action<T, TState> _onNext;

    /// <summary>Error notification callback.</summary>
    private readonly Action<Exception, TState>? _onError;

    /// <summary>Completion notification callback.</summary>
    private readonly Action<Result, TState>? _onCompleted;

    /// <summary>Initializes a new instance of the <see cref="StatefulWitness{T, TState}"/> class.</summary>
    /// <param name="state">The callback state.</param>
    /// <param name="onNext">Next notification callback.</param>
    /// <param name="onError">Error notification callback.</param>
    /// <param name="onCompleted">Completion notification callback.</param>
    /// <exception cref="ArgumentNullException"><paramref name="onNext"/> is <see langword="null"/>.</exception>
    public StatefulWitness(
        TState state,
        Action<T, TState> onNext,
        Action<Exception, TState>? onError,
        Action<Result, TState>? onCompleted)
    {
        _state = state;
        _onNext = onNext ?? throw new ArgumentNullException(nameof(onNext));
        _onError = onError;
        _onCompleted = onCompleted;
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnCompleted() => _onCompleted?.Invoke(Result.Success, _state);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnError(Exception error) => (_onError ?? Rethrow)(error, _state);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnNext(T value) => _onNext(value, _state);

    /// <summary>Rethrows an error that has no handler, keeping its stack trace.</summary>
    /// <param name="error">The error to rethrow.</param>
    /// <param name="state">The unused observer state.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Rethrow(Exception error, TState state) => Witness.RethrowIfNotNull(error);
}
