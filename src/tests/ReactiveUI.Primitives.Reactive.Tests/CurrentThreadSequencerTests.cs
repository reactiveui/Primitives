// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Disposables;
using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Reactive.Concurrency;

namespace ReactiveUI.Primitives.Reactive.Tests;

/// <summary>Verifies <see cref="CurrentThreadSequencer"/> forwards to System.Reactive's current-thread scheduler, trampoline flag included.</summary>
public class CurrentThreadSequencerTests
{
    /// <summary>The most values a generated run nests inside the trampoline.</summary>
    private const int MaxNestedValues = 8;

    /// <summary>Verifies the exposed instance is System.Reactive's current-thread scheduler singleton.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenInstanceRead_ThenItIsTheCurrentThreadScheduler() =>
        await Assert.That(CurrentThreadSequencer.Instance)
            .IsSameReferenceAs(System.Reactive.Concurrency.CurrentThreadScheduler.Instance);

    /// <summary>Verifies the schedule-required flag mirrors System.Reactive's.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenScheduleRequiredRead_ThenItMirrorsTheCurrentThreadScheduler() =>
        await Assert.That(CurrentThreadSequencer.IsScheduleRequired)
            .IsEqualTo(System.Reactive.Concurrency.CurrentThreadScheduler.IsScheduleRequired);

    /// <summary>Verifies the flag reports false while running inside the trampoline.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenInsideTrampoline_ThenScheduleIsNotRequired()
    {
        StrongBox<bool> observedInsideTrampoline = new(true);

        _ = CurrentThreadSequencer.Instance.Schedule(
            observedInsideTrampoline,
            static (_, state) =>
            {
                state.Value = CurrentThreadSequencer.IsScheduleRequired;
                return Disposable.Empty;
            });

        await Assert.That(observedInsideTrampoline.Value).IsFalse();
    }

    /// <summary>
    /// For any values, work started from outside the trampoline and nested inside it runs once per value in order, and
    /// each handle disposes the resource its work returned.
    /// </summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task RunTrampolineRunsNestedWorkOnceInOrderForAnyValues() =>
        await Assert.That(static () => Gen.Int.Array[0, MaxNestedValues].Sample(static values =>
        {
            List<int> ran = [];
            List<int> disposed = [];
            List<IDisposable> handles = [];
            var outer = CurrentThreadSequencer.RunTrampoline(
                (values, ran, disposed, handles),
                static state =>
                {
                    foreach (var value in state.values)
                    {
                        state.handles.Add(CurrentThreadSequencer.RunTrampoline(
                            (value, state.ran, state.disposed),
                            static inner =>
                            {
                                inner.ran.Add(inner.value);
                                return Disposable.Create(inner, static s => s.disposed.Add(s.value));
                            }));
                    }

                    return Disposable.Empty;
                });

            outer.Dispose();
            foreach (var handle in handles)
            {
                handle.Dispose();
            }

            return ran.SequenceEqual(values) && disposed.SequenceEqual(values) && CurrentThreadSequencer.IsScheduleRequired;
        })).ThrowsNothing();

    /// <summary>Verifies <see cref="CurrentThreadSequencer.RunTrampoline{TState}"/> schedules when outside the trampoline and runs inline inside it.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenRunTrampolineInvokedOutsideAndInside_ThenExecutesBothPaths()
    {
        StrongBox<int> steps = new();
        StrongBox<bool> disposed = new();

        var outer = CurrentThreadSequencer.RunTrampoline(
            (steps, disposed),
            static state =>
            {
                state.steps.Value++;
                return CurrentThreadSequencer.RunTrampoline(
                    state,
                    static innerState =>
                    {
                        innerState.steps.Value++;
                        return Disposable.Create(innerState.disposed, static box => box.Value = true);
                    });
            });

        await Assert.That(steps.Value).IsEqualTo(1 + 1);
        outer.Dispose();
        await Assert.That(disposed.Value).IsTrue();
    }
}
