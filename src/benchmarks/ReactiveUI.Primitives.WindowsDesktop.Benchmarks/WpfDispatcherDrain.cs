// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Windows.Threading;

namespace ReactiveUI.Primitives.Benchmarks;

/// <summary>Runs every queued WPF dispatcher operation to completion on the calling thread.</summary>
internal static class WpfDispatcherDrain
{
    /// <summary>Runs queued operations at Normal priority or higher, then returns.</summary>
    /// <param name="dispatcher">The dispatcher of the calling thread.</param>
    /// <remarks>
    /// The benchmark thread owns the dispatcher but never runs a message loop. A nested frame is pushed instead. Its
    /// stop marker is queued at Background priority, which is below the Normal priority every benchmark posts at, so
    /// all benchmark work has run by the time the marker ends the frame. No timer or sleep is involved.
    /// </remarks>
    internal static void Run(Dispatcher dispatcher)
    {
        DispatcherFrame frame = new();
        _ = dispatcher.BeginInvoke(
            DispatcherPriority.Background,
            new DispatcherOperationCallback(static state =>
            {
                ((DispatcherFrame)state).Continue = false;
                return null;
            }),
            frame);
        Dispatcher.PushFrame(frame);
    }
}
