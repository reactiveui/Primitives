// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.ExceptionServices;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Blazor.Reactive.Concurrency;
#else
namespace ReactiveUI.Primitives.Blazor.Concurrency;
#endif

/// <summary>Posts work through a Blazor renderer and routes the faults of the renderer task to a sink.</summary>
internal static class RendererFaults
{
    /// <summary>Marshals a drain callback through the renderer and observes the task it returns.</summary>
    /// <param name="invokeAsync">Runs work through the renderer.</param>
    /// <param name="drain">The drain callback.</param>
    /// <param name="sink">Receives a fault of the renderer task.</param>
    /// <returns><see langword="true"/>, since the renderer always accepts the work.</returns>
    internal static bool Post(Func<Action, Task> invokeAsync, Action drain, IRendererFaultSink sink)
    {
        Observe(invokeAsync(drain), sink, RegisterFaultContinuation);
        return true;
    }

    /// <summary>Registers fault observation unless the renderer task has already succeeded.</summary>
    /// <param name="task">The renderer task to observe.</param>
    /// <param name="sink">Receives the fault.</param>
    /// <param name="register">Registers the task and its sink for fault notification.</param>
    internal static void Observe(Task task, IRendererFaultSink sink, Action<Task, IRendererFaultSink> register)
    {
        if (task.IsCompletedSuccessfully)
        {
            return;
        }

        register(task, sink);
    }

    /// <summary>Forwards a renderer task's base exception when the task faulted.</summary>
    /// <param name="task">The renderer task whose state changed.</param>
    /// <param name="sink">Receives the fault.</param>
    internal static void Complete(Task task, IRendererFaultSink sink)
    {
        if (!task.IsFaulted)
        {
            return;
        }

        Handle(sink, task.Exception!.GetBaseException(), Rethrow);
    }

    /// <summary>Hands a fault to the sink's handler, or to <paramref name="rethrow"/> when the sink has none.</summary>
    /// <param name="sink">The sink whose handler receives the fault.</param>
    /// <param name="exception">The observed fault.</param>
    /// <param name="rethrow">The fallback invoked when no fault handler is configured.</param>
    internal static void Handle(IRendererFaultSink sink, Exception exception, Action<Exception> rethrow)
    {
        var handler = sink.UnhandledExceptionHandler;
        if (handler is not null)
        {
            handler(exception);
            return;
        }

        rethrow(exception);
    }

    /// <summary>Registers notification for a renderer task that faults.</summary>
    /// <param name="task">The renderer task to observe.</param>
    /// <param name="sink">The sink receiving the fault notification.</param>
    /// <remarks>Excluded from coverage: the continuation only runs when a real renderer task faults on the thread pool,
    /// and <see cref="Complete"/>, which it calls, is covered directly.</remarks>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static void RegisterFaultContinuation(Task task, IRendererFaultSink sink) =>
        _ = task.ContinueWith(
            static (completed, state) => Complete(completed, (IRendererFaultSink)state!),
            sink,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>Rethrows a fault on the thread pool with its captured stack.</summary>
    /// <param name="exception">The fault to rethrow.</param>
    /// <remarks>Excluded from coverage: running it crashes the test host by design, since it rethrows on a pool thread.</remarks>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static void Rethrow(Exception exception) =>
        _ = ThreadPool.UnsafeQueueUserWorkItem(
            static state => ((ExceptionDispatchInfo)state!).Throw(),
            ExceptionDispatchInfo.Capture(exception));
}
