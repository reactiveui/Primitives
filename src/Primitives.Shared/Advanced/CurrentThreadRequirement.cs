// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Advanced;
#else
namespace ReactiveUI.Primitives.Advanced;
#endif

/// <summary>Shared current-thread requirement checks for advanced signals.</summary>
internal static class CurrentThreadRequirement
{
    /// <summary>Determines whether a source requires current-thread subscription.</summary>
    /// <typeparam name="T">The source value type.</typeparam>
    /// <param name="source">The source observable.</param>
    /// <returns><see langword="true"/> when the source requires current-thread subscription.</returns>
    internal static bool IsRequired<T>(IObservable<T> source) =>
        source is IRequireCurrentThread<T> currentThread && currentThread.IsRequiredSubscribeOnCurrentThread();
}
