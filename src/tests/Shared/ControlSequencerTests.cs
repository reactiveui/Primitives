// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_TESTS
using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Reactive.Concurrency;
using TUnit.Assertions.Enums;
namespace ReactiveUI.Primitives.WinForms.Reactive.Tests;
#else
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;
namespace ReactiveUI.Primitives.WinForms.Tests;
#endif

/// <summary>Tests of <see cref="ControlSequencer"/> that the plain and System.Reactive flavours share.</summary>
public sealed partial class ControlSequencerTests
{
    /// <summary>The second value in a scheduled batch.</summary>
    private const int SecondValue = 2;

    /// <summary>The lookup returns the bound main sequencer for its control and one cached sequencer for any other.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForCachesOneSequencerPerControl()
    {
        using var mainControl = CreateControl();
        using var other = CreateControl();
        ControlSequencer main = new(mainControl);

        var cached = ControlSequencer.For(other, main);

        await Assert.That(ControlSequencer.For(mainControl, main)).IsSameReferenceAs(main);
        await Assert.That(cached.Control).IsSameReferenceAs(other);
        await Assert.That(ControlSequencer.For(other, null)).IsSameReferenceAs(cached);
        await Assert.That(ControlSequencer.For(other)).IsSameReferenceAs(cached);
    }

    /// <summary>Constructor validation rejects a missing control.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ConstructorRejectsNullControl() =>
        await Assert.That(static () => new ControlSequencer(null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>The calling thread owns the sequencer unless the control's handle belongs to another thread.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task CheckAccessFollowsTheControlHandle()
    {
        using var local = CreateControl();
        var remote = await RunOnStaThread(static () =>
        {
            var control = CreateControl();
            _ = control.Handle;
            return control;
        });

        await Assert.That(new ControlSequencer(local).CheckAccess()).IsTrue();
        await Assert.That(new ControlSequencer(remote).CheckAccess()).IsFalse();
    }

    /// <summary>The per-control lookup rejects a missing control.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForRejectsNullControl() =>
        await Assert.That(static () => ControlSequencer.For(null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>A missing handle rejects a post before invoking the native dispatcher.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task TryPostWithoutAHandleDoesNotInvoke()
    {
        using var control = CreateControl();
        var accepted = ControlDispatch.TryPost(
            control,
            false,
            static () => { },
            static (_, _) => throw new InvalidOperationException("Unexpected dispatch."));
        await Assert.That(accepted).IsFalse();
    }

    /// <summary>A live handle forwards exactly the supplied callback.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task TryPostWithAHandleForwardsTheCallback()
    {
        using var control = CreateControl();
        var calls = 0;
        Action callback = () => calls++;
        Action? posted = null;
        var accepted = ControlDispatch.TryPost(control, true, callback, (_, drain) => posted = drain);
        await Assert.That(accepted).IsTrue();
        await Assert.That<Action?>(posted).IsSameReferenceAs(callback);
        await Assert.That(calls).IsEqualTo(0);
        posted!();
        await Assert.That(calls).IsEqualTo(1);
    }

    /// <summary>A disappeared handle rejects the post while disposal propagates the failure.</summary>
    /// <param name="dispose">Whether disposal occurs during dispatch.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TryPostHandlesDispatcherFailureAccordingToDisposal(bool dispose)
    {
        using var control = CreateControl();
        InvalidOperationException failure = new("Handle lost.");
        bool Post() => ControlDispatch.TryPost(
            control,
            true,
            static () => { },
            (target, _) =>
            {
                if (dispose)
                {
                    target.Dispose();
                }

                throw failure;
            });
        if (dispose)
        {
            var observed = await Assert.That(Post).ThrowsExactly<InvalidOperationException>();
            await Assert.That(observed).IsSameReferenceAs(failure);
        }
        else
        {
            await Assert.That(Post()).IsFalse();
        }
    }

    /// <summary>Disposed controls reject work before dispatch.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task TryPostAfterDisposalThrows()
    {
        var control = CreateControl();
        control.Dispose();
        await Assert.That(() => ControlDispatch.TryPost(control, true, static () => { }, static (_, _) => { }))
            .ThrowsExactly<ObjectDisposedException>();
    }

    /// <summary>A thread that is not STA gets an error, and nothing is cached.</summary>
    /// <param name="apartment">The calling thread's apartment state.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(ApartmentState.MTA)]
    [Arguments(ApartmentState.Unknown)]
    public async Task BindMainRejectsAThreadThatIsNotStaAndCachesNothing(ApartmentState apartment)
    {
        ControlSequencer? slot = null;
        InvalidOperationException? error = null;
        try
        {
            _ = ControlSequencer.BindMain(ref slot, apartment);
        }
        catch (InvalidOperationException ex)
        {
            error = ex;
        }

        await Assert.That(error).IsNotNull();
        await Assert.That(slot).IsNull();
    }

    /// <summary>On an STA thread, Main owns a hidden control whose handle belongs to that thread, and the first binding stays bound.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task BindMainOnAnStaThreadCreatesTheHandleOnThatThread()
    {
        var captured = await RunOnStaThread(static () =>
        {
            ControlSequencer? slot = null;
            var bound = ControlSequencer.BindMain(ref slot, ApartmentState.STA);
            var rebound = ControlSequencer.BindMain(ref slot, ApartmentState.STA);
            return (Bound: bound, Rebound: rebound, Slot: slot, bound.Control.IsHandleCreated, bound.Control.InvokeRequired);
        });

        await Assert.That(captured.IsHandleCreated).IsTrue();
        await Assert.That(captured.InvokeRequired).IsFalse();
        await Assert.That(captured.Slot).IsSameReferenceAs(captured.Bound);
        await Assert.That(captured.Rebound).IsSameReferenceAs(captured.Bound);
    }

    /// <summary>Once an STA thread binds Main, every thread gets the same sequencer.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task MainIsSharedWithEveryThreadOnceAnStaThreadBindsIt()
    {
        var onSta = await RunOnStaThread(static () => ControlSequencer.Main);
        var onPool = await Task.Run(static () => ControlSequencer.Main);

        await Assert.That(onPool).IsSameReferenceAs(onSta);
    }

    /// <summary>Runs a function on a fresh STA thread and returns its result or exception.</summary>
    /// <typeparam name="T">The result type.</typeparam>
    /// <param name="func">The function to run.</param>
    /// <returns>The function's result.</returns>
    private static Task<T> RunOnStaThread<T>(Func<T> func)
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

    /// <summary>Creates a control without changing the caller's synchronization context.</summary>
    /// <returns>The control.</returns>
    private static Control CreateControl()
    {
        var previous = SynchronizationContext.Current;
        try
        {
            return new();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }
    }
}
