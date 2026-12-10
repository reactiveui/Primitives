// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Blazor.Concurrency;

namespace ReactiveUI.Primitives.Blazor.Tests;

/// <summary>Tests for <see cref="RendererFaults"/>, which routes the faults of renderer tasks to a sequencer's handler.</summary>
public sealed class RendererFaultsTests
{
    /// <summary>The failure reported by a rejected renderer operation.</summary>
    private const string RendererFailure = "renderer rejected";

    /// <summary>The renderer task states a fault observer can see.</summary>
    private enum RendererTaskState
    {
        /// <summary>The task ran to completion.</summary>
        Succeeded = 0,

        /// <summary>The task has not finished.</summary>
        Pending = 1,

        /// <summary>The task was canceled.</summary>
        Canceled = 2,

        /// <summary>The task faulted.</summary>
        Faulted = 3,
    }

    /// <summary>A successful renderer task needs no fault registration.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ObserveSkipsRegistrationForASuccessfulTask()
    {
        BlazorRendererSequencer sequencer = new(static _ => Task.CompletedTask);
        var registered = false;

        RendererFaults.Observe(Task.CompletedTask, sequencer, (_, _) => registered = true);

        await Assert.That(registered).IsFalse();
    }

    /// <summary>A pending renderer task keeps its sink and forwards a later base exception.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ObserveForwardsALaterFaultOfAPendingTask()
    {
        BlazorRendererSequencer sequencer = new(static _ => Task.CompletedTask);
        TaskCompletionSource<bool> renderer = new(TaskCreationOptions.RunContinuationsAsynchronously);
        List<Exception> observed = [];
        sequencer.UnhandledExceptionHandler = observed.Add;
        Task? registeredTask = null;
        IRendererFaultSink? registeredSink = null;
        RendererFaults.Observe(renderer.Task, sequencer, (task, sink) =>
        {
            registeredTask = task;
            registeredSink = sink;
        });

        await Assert.That(ReferenceEquals(registeredTask, renderer.Task)).IsTrue();
        await Assert.That(registeredSink).IsSameReferenceAs(sequencer);
        await Assert.That(observed).IsEmpty();

        InvalidOperationException fault = new(RendererFailure);
        renderer.SetException(new AggregateException(fault));
        RendererFaults.Complete(registeredTask!, registeredSink!);

        await Assert.That(observed).HasSingleItem();
        await Assert.That(observed[0]).IsSameReferenceAs(fault);
    }

    /// <summary>Pending, successful, and canceled renderer tasks produce no fault notification.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CompleteIgnoresATaskThatDidNotFault()
    {
        BlazorRendererSequencer sequencer = new(static _ => Task.CompletedTask);
        List<Exception> observed = [];
        sequencer.UnhandledExceptionHandler = observed.Add;
        TaskCompletionSource<bool> pending = new(TaskCreationOptions.RunContinuationsAsynchronously);

        RendererFaults.Complete(pending.Task, sequencer);
        RendererFaults.Complete(Task.CompletedTask, sequencer);
        RendererFaults.Complete(Task.FromCanceled(new(true)), sequencer);

        await Assert.That(observed).IsEmpty();
    }

    /// <summary>A configured handler receives the fault; otherwise the fallback receives it.</summary>
    /// <param name="hasHandler">True when a renderer fault handler is configured.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task HandleSendsTheFaultToOneDestination(bool hasHandler)
    {
        BlazorRendererSequencer sequencer = new(static _ => Task.CompletedTask);
        List<Exception> handled = [];
        List<Exception> rethrown = [];
        sequencer.UnhandledExceptionHandler = hasHandler ? handled.Add : null;
        InvalidOperationException fault = new(RendererFailure);

        RendererFaults.Handle(sequencer, fault, rethrown.Add);

        await Assert.That(handled.Count).IsEqualTo(hasHandler ? 1 : 0);
        await Assert.That(rethrown.Count).IsEqualTo(hasHandler ? 0 : 1);
        await Assert.That((hasHandler ? handled : rethrown)[0]).IsSameReferenceAs(fault);
    }

    /// <summary>For every task state and handler setting, a fault is registered only for an unfinished or failed task,
    /// and reaches the handler exactly once only when the task faulted.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ObserveAndCompleteRouteEachFaultExactlyOnce() =>
        await Assert.That(static () => Gen.Select(Gen.Enum<RendererTaskState>(), Gen.Bool).Sample(static (state, hasHandler) =>
        {
            BlazorRendererSequencer sequencer = new(static _ => Task.CompletedTask);
            List<Exception> handled = [];
            List<Exception> rethrown = [];
            sequencer.UnhandledExceptionHandler = hasHandler ? handled.Add : null;
            InvalidOperationException fault = new(RendererFailure);
            var task = state switch
            {
                RendererTaskState.Succeeded => Task.CompletedTask,
                RendererTaskState.Pending => new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously).Task,
                RendererTaskState.Canceled => Task.FromCanceled(new(true)),
                _ => Task.FromException(fault),
            };

            var registrations = 0;
            RendererFaults.Observe(task, sequencer, (registered, sink) =>
            {
                registrations++;
                if (registered.IsFaulted)
                {
                    RendererFaults.Handle(sink, registered.Exception!.GetBaseException(), rethrown.Add);
                }
            });

            return registrations == (state == RendererTaskState.Succeeded ? 0 : 1)
                && handled.Count + rethrown.Count == (state == RendererTaskState.Faulted ? 1 : 0)
                && (state != RendererTaskState.Faulted || (hasHandler ? handled : rethrown)[0] == fault);
        })).ThrowsNothing();
}
