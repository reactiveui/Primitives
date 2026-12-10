// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Windows.Forms;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Concurrency;
#else
namespace ReactiveUI.Primitives.Concurrency;
#endif

/// <summary>Binds and posts through the Windows Forms control that a control sequencer marshals work to.</summary>
internal static class ControlDispatch
{
    /// <summary>Caches the shared main-thread sequencer for a hidden control on the calling thread, keeping the first one bound.</summary>
    /// <typeparam name="TSequencer">The sequencer type.</typeparam>
    /// <param name="slot">The field that holds the shared sequencer.</param>
    /// <param name="apartment">The calling thread's apartment state.</param>
    /// <param name="create">Creates the sequencer for the hidden control.</param>
    /// <returns>The shared sequencer.</returns>
    /// <exception cref="InvalidOperationException"><paramref name="apartment"/> is not <see cref="ApartmentState.STA"/>.</exception>
    internal static TSequencer BindMain<TSequencer>(ref TSequencer? slot, ApartmentState apartment, Func<Control, TSequencer> create)
        where TSequencer : class
    {
        if (apartment != ApartmentState.STA)
        {
            throw new InvalidOperationException(
                "The calling thread is not a Windows Forms UI thread. Read ControlSequencer.Main first on the STA thread that runs the message loop.");
        }

        Control control = new();
        _ = control.Handle;
        var created = create(control);
        var bound = Interlocked.CompareExchange(ref slot, created, null);
        if (bound is null)
        {
            return created;
        }

        control.Dispose();
        return bound;
    }

    /// <summary>Posts work when the control is live and its handle is available.</summary>
    /// <param name="control">The control whose disposal state is checked.</param>
    /// <param name="handleCreated">Whether the control handle is available.</param>
    /// <param name="drain">The callback to post.</param>
    /// <param name="beginInvoke">Posts the callback to the control.</param>
    /// <returns>False if the handle is unavailable or disappears while posting.</returns>
    /// <exception cref="ObjectDisposedException">The control has been disposed.</exception>
    internal static bool TryPost(Control control, bool handleCreated, Action drain, Action<Control, Action> beginInvoke)
    {
        ObjectDisposedExceptionHelper.ThrowIf(control.IsDisposed, control);

        if (!handleCreated)
        {
            return false;
        }

        try
        {
            beginInvoke(control, drain);
            return true;
        }
        catch (InvalidOperationException) when (!control.IsDisposed)
        {
            return false;
        }
    }

    /// <summary>Posts the drain through the control, or through the test hook when one was supplied.</summary>
    /// <param name="control">The control used to marshal work to the UI thread.</param>
    /// <param name="post">The test hook, or <see langword="null"/> to post through the control.</param>
    /// <param name="drain">The drain callback.</param>
    /// <returns>Whether the drain was posted.</returns>
    /// <exception cref="ObjectDisposedException">The control has been disposed.</exception>
    internal static bool Post(Control control, Func<Action, bool>? post, Action drain) =>
        post is null ? TryPost(control, control.IsHandleCreated, drain, BeginInvoke) : post(drain);

    /// <summary>Invokes the platform's asynchronous control dispatch.</summary>
    /// <param name="control">The target control.</param>
    /// <param name="drain">The callback to post.</param>
    /// <remarks>
    /// Excluded from coverage: this hands work to a real Windows Forms control, which needs a live message loop on a UI thread.
    /// A test on a real loop depends on that loop's timing and fails at random on a busy CI machine. The logic around
    /// this call is covered through the test hook.
    /// </remarks>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static void BeginInvoke(Control control, Action drain) => _ = control.BeginInvoke(drain);
}
