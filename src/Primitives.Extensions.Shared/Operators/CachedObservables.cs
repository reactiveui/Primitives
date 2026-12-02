// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Extensions.Reactive.Operators;
#else
namespace ReactiveUI.Primitives.Extensions.Operators;
#endif

/// <summary>Shared, cached observable singletons for frequently emitted trivial values.</summary>
public static class CachedObservables
{
    /// <summary>Gets a cached observable that synchronously emits a single <see cref="RxVoid.Default"/> and completes.</summary>
    public static IObservable<RxVoid> UnitDefault { get; } = new SingleValueSignal<RxVoid>(RxVoid.Default);
}
