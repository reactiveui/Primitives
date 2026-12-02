// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Concurrency;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Schedules isolated observer notification work.</summary>
internal interface IObserverNotificationScheduler
{
    /// <summary>Schedules the supplied work item for asynchronous execution.</summary>
    /// <param name="item">The observer work item.</param>
    void Schedule(IWorkItem item);
}
