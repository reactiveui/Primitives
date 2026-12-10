// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Windows.Threading;

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>Runs WPF dispatcher work on dedicated STA threads for the WPF test projects.</summary>
internal static class WpfDispatcherThreads
{
    /// <summary>Runs a function on a fresh STA thread and returns its result or exception.</summary>
    /// <typeparam name="T">The result type.</typeparam>
    /// <param name="func">The function to run.</param>
    /// <returns>The function's result.</returns>
    internal static Task<T> RunOnNewThread<T>(Func<T> func)
    {
        TaskCompletionSource<T> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Thread thread = new(() =>
        {
            try
            {
                completion.SetResult(func());
            }
            catch (Exception ex)
            {
                completion.SetException(ex);
            }
        });
        thread.SetApartmentState(ApartmentState.STA);
        thread.Start();
        return completion.Task;
    }

    /// <summary>Starts a background STA thread that runs a real dispatcher loop until the dispatcher shuts down.</summary>
    /// <returns>The running loop's dispatcher; call <see cref="Dispatcher.InvokeShutdown"/> to end the loop.</returns>
    internal static Task<Dispatcher> StartDispatcherLoop()
    {
        TaskCompletionSource<Dispatcher> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Thread loop = new(() =>
        {
            // Work posted before Run starts waits in the queue, so the caller can schedule as soon as this completes.
            started.SetResult(Dispatcher.CurrentDispatcher);
            Dispatcher.Run();
        });
        loop.SetApartmentState(ApartmentState.STA);
        loop.IsBackground = true;
        loop.Start();
        return started.Task;
    }
}
