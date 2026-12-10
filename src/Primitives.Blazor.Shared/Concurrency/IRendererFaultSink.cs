// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Blazor.Reactive.Concurrency;
#else
namespace ReactiveUI.Primitives.Blazor.Concurrency;
#endif

/// <summary>Receives the faults of the renderer tasks a sequencer posts.</summary>
internal interface IRendererFaultSink
{
    /// <summary>Gets the handler for renderer faults, or <see langword="null"/> to rethrow them on the thread pool.</summary>
    Action<Exception>? UnhandledExceptionHandler { get; }
}
