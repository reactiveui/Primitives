// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_TESTS
using System.Reactive.Concurrency;
using System.Runtime.CompilerServices;
using Microsoft.Maui;
using Microsoft.Maui.Dispatching;
using ReactiveUI.Primitives.Reactive.Concurrency;
namespace ReactiveUI.Primitives.Maui.Reactive.Tests;
#else
using System.Runtime.CompilerServices;
using Microsoft.Maui;
using Microsoft.Maui.Dispatching;
using ReactiveUI.Primitives.Concurrency;
namespace ReactiveUI.Primitives.Maui.Tests;
#endif

/// <summary>Tests of <see cref="MauiDispatcherSequencer"/> that the plain and System.Reactive flavours share.</summary>
public sealed partial class MauiDispatcherSequencerTests
{
    /// <summary>The values an immediate burst produces, in the FIFO order asserted.</summary>
    private static readonly int[] ExpectedBurst = [1, 2, 3];

    /// <summary>Installs a dispatcher provider that returns the dispatcher each test thread registers.</summary>
    [Before(Class)]
    public static void InstallThreadDispatcherProvider() => _ = DispatcherProvider.SetCurrent(new ThreadDispatcherProvider());

    /// <summary>The lookup returns the bound main sequencer for its dispatcher and one cached sequencer for any other.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ForCachesOneSequencerPerDispatcher()
    {
        FakeDispatcher mainDispatcher = new();
        FakeDispatcher other = new();
        MauiDispatcherSequencer main = new(mainDispatcher);

        var cached = MauiDispatcherSequencer.For(other, main);

        await Assert.That(MauiDispatcherSequencer.For(mainDispatcher, main)).IsSameReferenceAs(main);
        await Assert.That(cached.Dispatcher).IsSameReferenceAs(other);
        await Assert.That(MauiDispatcherSequencer.For(other, null)).IsSameReferenceAs(cached);
        await Assert.That(MauiDispatcherSequencer.For(other)).IsSameReferenceAs(cached);
    }

    /// <summary>Verifies the constructor rejects a null dispatcher.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ConstructorRejectsNullDispatcher() =>
        await Assert.That(static () => new MauiDispatcherSequencer(null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>A thread without a dispatcher gets an error rather than a sequencer that could never run work.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task CurrentThrowsWhenTheThreadHasNoDispatcher() =>
        await Assert.That(static () => RunOnNewThread<MauiDispatcherSequencer?>(null, static () => MauiDispatcherSequencer.Current))
            .ThrowsExactly<InvalidOperationException>();

    /// <summary>Each thread gets its own cached sequencer bound to that thread's dispatcher.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task CurrentIsCachedPerThreadAndBoundToThatThreadsDispatcher()
    {
        FakeDispatcher firstDispatcher = new();
        FakeDispatcher secondDispatcher = new();

        var first = await RunOnNewThread(firstDispatcher, CaptureCurrent);
        var second = await RunOnNewThread(secondDispatcher, CaptureCurrent);

        await Assert.That(first.Repeat).IsSameReferenceAs(first.Sequencer);
        await Assert.That(first.Sequencer.Dispatcher).IsSameReferenceAs(firstDispatcher);
        await Assert.That(second.Sequencer).IsNotSameReferenceAs(first.Sequencer);
        await Assert.That(second.Sequencer.Dispatcher).IsSameReferenceAs(secondDispatcher);
    }

    /// <summary>Before an application exists, Main uses the calling thread's dispatcher and never the thread pool.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task MainFallsBackToCurrentBeforeAnApplicationExists()
    {
        if (IPlatformApplication.Current is not null)
        {
            return;
        }

        FakeDispatcher dispatcher = new();
        var captured = await RunOnNewThread(
            dispatcher,
            static () => (MauiDispatcherSequencer.Main, MauiDispatcherSequencer.Current));

        await Assert.That(captured.Main).IsSameReferenceAs(captured.Current);
        await Assert.That(captured.Main.Dispatcher).IsSameReferenceAs(dispatcher);
        await Assert.That(static () => RunOnNewThread<MauiDispatcherSequencer?>(null, static () => MauiDispatcherSequencer.Main))
            .ThrowsExactly<InvalidOperationException>();
    }

    /// <summary>The application's dispatcher comes from the running application's services.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ResolveApplicationDispatcherReadsTheApplicationServices()
    {
        FakeDispatcher dispatcher = new();

        await Assert.That(MauiDispatcherSequencer.ResolveApplicationDispatcher(null)).IsNull();
        await Assert.That(MauiDispatcherSequencer.ResolveApplicationDispatcher(new FakePlatformApplication(null))).IsNull();
        await Assert.That(MauiDispatcherSequencer.ResolveApplicationDispatcher(new FakePlatformApplication(new DispatcherServices(null))))
            .IsNull();
        await Assert.That(MauiDispatcherSequencer.ResolveApplicationDispatcher(new FakePlatformApplication(new DispatcherServices(dispatcher))))
            .IsSameReferenceAs(dispatcher);
    }

    /// <summary>Without an application dispatcher there is nothing to bind, and nothing is cached.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task BindMainReturnsNullWithoutAnApplicationDispatcher()
    {
        MauiDispatcherSequencer? slot = null;
        await Assert.That(MauiDispatcherSequencer.BindMain(ref slot, null)).IsNull();
        await Assert.That(slot).IsNull();
    }

    /// <summary>The first application dispatcher bound stays bound.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task BindMainKeepsTheFirstBinding()
    {
        FakeDispatcher first = new();
        FakeDispatcher second = new();
        MauiDispatcherSequencer? slot = null;

        var bound = MauiDispatcherSequencer.BindMain(ref slot, first);
        var rebound = MauiDispatcherSequencer.BindMain(ref slot, second);

        await Assert.That(bound).IsNotNull();
        await Assert.That(bound!.Dispatcher).IsSameReferenceAs(first);
        await Assert.That(slot).IsSameReferenceAs(bound);
        await Assert.That(rebound).IsSameReferenceAs(bound);
    }

    /// <summary>The calling thread owns the sequencer exactly when its dispatcher needs no dispatch.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task CheckAccessFollowsTheDispatcher()
    {
        FakeDispatcher dispatcher = new();
        MauiDispatcherSequencer sequencer = new(dispatcher);

        await Assert.That(sequencer.CheckAccess()).IsFalse();

        dispatcher.IsDispatchRequired = false;

        await Assert.That(sequencer.CheckAccess()).IsTrue();
    }

    /// <summary>The per-dispatcher lookup rejects a missing dispatcher.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task ForRejectsNullDispatcher() =>
        await Assert.That(static () => MauiDispatcherSequencer.For(null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>Reads <see cref="MauiDispatcherSequencer.Current"/> twice on the calling thread.</summary>
    /// <returns>Both reads.</returns>
    private static (MauiDispatcherSequencer Sequencer, MauiDispatcherSequencer Repeat) CaptureCurrent() =>
        (MauiDispatcherSequencer.Current, MauiDispatcherSequencer.Current);

    /// <summary>Runs a function on a fresh thread that reports the given dispatcher as its own.</summary>
    /// <typeparam name="T">The result type.</typeparam>
    /// <param name="dispatcher">The dispatcher the thread reports, or <see langword="null"/> for none.</param>
    /// <param name="func">The function to run.</param>
    /// <returns>The function's result.</returns>
    private static Task<T> RunOnNewThread<T>(IDispatcher? dispatcher, Func<T> func)
    {
        TaskCompletionSource<T> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Thread thread = new(() =>
        {
            ThreadDispatcherProvider.ForThread = dispatcher;
            try
            {
                completion.SetResult(func());
            }
            catch (Exception ex)
            {
                completion.SetException(ex);
            }
        });
        thread.Start();
        return completion.Task;
    }

    /// <summary>Dispatcher provider that reports the dispatcher registered by the calling thread.</summary>
    private sealed class ThreadDispatcherProvider : IDispatcherProvider
    {
        /// <summary>The dispatcher registered by the calling thread.</summary>
        [ThreadStatic]
        private static IDispatcher? _forThread;

        /// <summary>Gets or sets the dispatcher registered by the calling thread.</summary>
        public static IDispatcher? ForThread
        {
            get => _forThread;
            set => _forThread = value;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDispatcher? GetForCurrentThread() => _forThread;
    }

    /// <summary>Platform application that exposes the given services.</summary>
    /// <param name="services">The application services, or <see langword="null"/> before MAUI sets them.</param>
    private sealed class FakePlatformApplication(IServiceProvider? services) : IPlatformApplication
    {
        /// <inheritdoc/>
        public IServiceProvider Services => services!;

        /// <inheritdoc/>
        public IApplication Application => null!;
    }

    /// <summary>Service provider that resolves only <see cref="IDispatcher"/>.</summary>
    /// <param name="dispatcher">The dispatcher to return, or <see langword="null"/> for none.</param>
    private sealed class DispatcherServices(IDispatcher? dispatcher) : IServiceProvider
    {
        /// <inheritdoc/>
        public object? GetService(Type serviceType) => serviceType == typeof(IDispatcher) ? dispatcher : null;
    }

    /// <summary>Fake MAUI dispatcher that runs marshalled work synchronously and records how it was dispatched.</summary>
    private sealed class FakeDispatcher : IDispatcher
    {
        /// <summary>Gets the number of times <see cref="Dispatch(Action)"/> was called.</summary>
        public int DispatchCount { get; private set; }

        /// <summary>Gets the number of times <see cref="DispatchDelayed(TimeSpan, Action)"/> was called.</summary>
        public int DispatchDelayedCount { get; private set; }

        /// <summary>Gets the delay passed to the most recent <see cref="DispatchDelayed(TimeSpan, Action)"/> call.</summary>
        public TimeSpan LastDelay { get; private set; }

        /// <inheritdoc/>
        public bool IsDispatchRequired { get; set; } = true;

        /// <inheritdoc/>
        public bool Dispatch(Action action)
        {
            DispatchCount++;
            action();
            return true;
        }

        /// <inheritdoc/>
        public bool DispatchDelayed(TimeSpan delay, Action action)
        {
            DispatchDelayedCount++;
            LastDelay = delay;
            action();
            return true;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDispatcherTimer CreateTimer() => new FakeDispatcherTimer();

        /// <summary>Fake dispatcher timer that fires its tick immediately on start.</summary>
        private sealed class FakeDispatcherTimer : IDispatcherTimer
        {
            /// <inheritdoc/>
            public event EventHandler? Tick;

            /// <inheritdoc/>
            public TimeSpan Interval { get; set; }

            /// <inheritdoc/>
            public bool IsRepeating { get; set; }

            /// <inheritdoc/>
            public bool IsRunning { get; private set; }

            /// <inheritdoc/>
            public void Start()
            {
                IsRunning = true;
                Tick?.Invoke(this, EventArgs.Empty);
            }

            /// <inheritdoc/>
            public void Stop() => IsRunning = false;
        }
    }
}
