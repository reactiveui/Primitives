// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Signals;
#else
namespace ReactiveUI.Primitives.Signals;
#endif

/// <summary>State projection helpers.</summary>
public static class StateSignalExtensions
{
    /// <summary>State projection operators for an observable source sequence.</summary>
    /// <typeparam name="TSource">The source value type.</typeparam>
    /// <param name="source">The source sequence.</param>
    extension<TSource>(IObservable<TSource> source)
    {
        /// <summary>Projects an observable sequence into a read-only state signal.</summary>
        /// <typeparam name="TResult">The projected value type.</typeparam>
        /// <param name="initialValue">The initial projected value.</param>
        /// <param name="selector">The projection function.</param>
        /// <returns>A read-only projected state.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ReadOnlyState<TResult> ToReadOnlyState<TResult>(
            TResult initialValue,
            Func<TSource, TResult> selector) =>
            CreateSafeSignal<TResult>.CreateReadOnlyState(source, initialValue, selector);
    }
}
