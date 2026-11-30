// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Reactive.Concurrency;

/// <summary>A scheduled, cancellable unit of work drained by a <see cref="CoalescingDispatchState"/>.</summary>
internal interface IDispatchWorkItem : IDisposable
{
    /// <summary>Executes the work unless it has been cancelled.</summary>
    void Run();
}
