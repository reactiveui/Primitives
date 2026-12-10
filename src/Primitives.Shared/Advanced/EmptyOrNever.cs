// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Advanced;
#else
namespace ReactiveUI.Primitives.Advanced;
#endif

/// <summary>Short-circuits operators over a source that never emits a value.</summary>
internal static class EmptyOrNever
{
    /// <summary>Returns the matching empty or never result for such a source, otherwise builds the operator.</summary>
    /// <typeparam name="TSource">The source element type.</typeparam>
    /// <typeparam name="TResult">The result element type.</typeparam>
    /// <typeparam name="TState">The operator arguments.</typeparam>
    /// <param name="source">The source sequence.</param>
    /// <param name="state">The operator arguments passed to <paramref name="create"/>.</param>
    /// <param name="create">Builds the operator for a source that may emit.</param>
    /// <returns>The empty or never result, or the operator.</returns>
    internal static IObservable<TResult> Map<TSource, TResult, TState>(
        IObservable<TSource> source,
        TState state,
        Func<IObservable<TSource>, TState, IObservable<TResult>> create) =>
        source switch
        {
            ImmutableEmptySignal<TSource> => ImmutableEmptySignal<TResult>.Instance,
            ImmutableNeverSignal<TSource> => ImmutableNeverSignal<TResult>.Instance,
            _ => create(source, state),
        };
}
