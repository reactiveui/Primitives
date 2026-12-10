// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Advanced;

/// <summary>Observer that forwards notifications to delegates.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
[System.Diagnostics.DebuggerDisplay("CallbackWitness: OnNext = {_onNext}, OnError = {_onError}, OnCompleted = {_onCompleted}")]
public sealed class CallbackWitness<T> : IObserver<T>
{
    /// <summary>Next notification callback.</summary>
    private readonly Action<T> _onNext;

    /// <summary>Error notification callback.</summary>
    private readonly Action<Exception>? _onError;

    /// <summary>Completion notification callback.</summary>
    private readonly Action<Result>? _onCompleted;

    /// <summary>Initializes a new instance of the <see cref="CallbackWitness{T}"/> class.</summary>
    /// <param name="onNext">Next notification callback.</param>
    /// <param name="onError">Error notification callback.</param>
    /// <param name="onCompleted">Completion notification callback.</param>
    /// <exception cref="ArgumentNullException"><paramref name="onNext"/> is <see langword="null"/>.</exception>
    public CallbackWitness(Action<T> onNext, Action<Exception>? onError, Action<Result>? onCompleted)
    {
        _onNext = onNext ?? throw new ArgumentNullException(nameof(onNext));
        _onError = onError;
        _onCompleted = onCompleted;
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnCompleted() => _onCompleted?.Invoke(Result.Success);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnError(Exception error) => (_onError ?? Witness.RethrowIfNotNull)(error);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnNext(T value) => _onNext(value);
}
