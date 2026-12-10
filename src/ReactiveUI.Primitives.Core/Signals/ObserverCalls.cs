// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Signals;

/// <summary>Delivers one notification to every observer in a copy-on-write observer set.</summary>
internal static class ObserverCalls
{
    /// <summary>Delivers <paramref name="call"/> to the observers in <paramref name="snapshot"/>.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <typeparam name="TCall">The notification.</typeparam>
    /// <param name="snapshot">Nothing, one observer, or an observer array.</param>
    /// <param name="call">The notification to deliver.</param>
    internal static void Deliver<T, TCall>(object? snapshot, TCall call)
        where TCall : struct, IObserverCall<T>
    {
        if (snapshot is IObserver<T> single)
        {
            call.Invoke(single);
            return;
        }

        if (snapshot is not IObserver<T>[] many)
        {
            return;
        }

        for (var i = 0; i < many.Length; i++)
        {
            call.Invoke(many[i]);
        }
    }

    /// <summary>Delivers a value.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="Value">The value.</param>
    internal readonly record struct Next<T>(T Value) : IObserverCall<T>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Invoke(IObserver<T> observer) => observer.OnNext(Value);
    }

    /// <summary>Delivers an error.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="Exception">The error.</param>
    internal readonly record struct Error<T>(Exception Exception) : IObserverCall<T>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Invoke(IObserver<T> observer) => observer.OnError(Exception);
    }

    /// <summary>Delivers completion.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    internal readonly record struct Completed<T> : IObserverCall<T>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Invoke(IObserver<T> observer) => observer.OnCompleted();
    }
}
