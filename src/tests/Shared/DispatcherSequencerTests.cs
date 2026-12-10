// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_TESTS
using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Windows.Threading;
using ReactiveUI.Primitives.Reactive.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;
namespace ReactiveUI.Primitives.Wpf.Reactive.Tests;
#else
using System.Windows.Threading;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;
namespace ReactiveUI.Primitives.Wpf.Tests;
#endif

/// <summary>Tests of <see cref="DispatcherSequencer"/> that the plain and System.Reactive flavours share.</summary>
public sealed partial class DispatcherSequencerTests
{
    /// <summary>The second value in a scheduled batch.</summary>
    private const int SecondValue = 2;

    /// <summary>The lookup returns the bound main sequencer for its dispatcher and one cached sequencer for any other.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForCachesOneSequencerPerDispatcher()
    {
        var mainDispatcher = await WpfDispatcherThreads.RunOnNewThread(static () => Dispatcher.CurrentDispatcher);
        var other = await WpfDispatcherThreads.RunOnNewThread(static () => Dispatcher.CurrentDispatcher);
        DispatcherSequencer main = new(mainDispatcher);

        var cached = DispatcherSequencer.For(other, main);

        await Assert.That(DispatcherSequencer.For(mainDispatcher, main)).IsSameReferenceAs(main);
        await Assert.That(cached.Dispatcher).IsSameReferenceAs(other);
        await Assert.That(cached.Priority).IsEqualTo(DispatcherPriority.Normal);
        await Assert.That(DispatcherSequencer.For(other, null)).IsSameReferenceAs(cached);
        await Assert.That(DispatcherSequencer.For(other)).IsSameReferenceAs(cached);
    }

    /// <summary>Constructor validation rejects a missing dispatcher.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ConstructorRejectsNullDispatcher()
    {
        await Assert.That(static () => new DispatcherSequencer(null!)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(static () => new DispatcherSequencer(null!, DispatcherPriority.Normal))
            .ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>A thread without a dispatcher gets an error rather than a sequencer that could never run work.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task CurrentThrowsWhenTheThreadHasNoDispatcher() =>
        await Assert.That(static () => WpfDispatcherThreads.RunOnNewThread<DispatcherSequencer?>(static () => DispatcherSequencer.Current))
            .ThrowsExactly<InvalidOperationException>();

    /// <summary>Each thread gets its own cached sequencer bound to that thread's dispatcher.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task CurrentIsCachedPerThreadAndBoundToThatThreadsDispatcher()
    {
        var first = await WpfDispatcherThreads.RunOnNewThread(CaptureCurrent);
        var second = await WpfDispatcherThreads.RunOnNewThread(CaptureCurrent);

        await Assert.That(first.Repeat).IsSameReferenceAs(first.Sequencer);
        await Assert.That(first.Sequencer.Dispatcher).IsSameReferenceAs(first.Dispatcher);
        await Assert.That(first.Sequencer.Priority).IsEqualTo(DispatcherPriority.Normal);
        await Assert.That(second.Sequencer).IsNotSameReferenceAs(first.Sequencer);
        await Assert.That(second.Sequencer.Dispatcher).IsSameReferenceAs(second.Dispatcher);
    }

    /// <summary>Before an application exists, Main uses the calling thread's dispatcher without caching it.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task MainFallsBackToCurrentBeforeAnApplicationExists()
    {
        if (System.Windows.Application.Current is not null)
        {
            return;
        }

        var captured = await WpfDispatcherThreads.RunOnNewThread(static () =>
        {
            _ = Dispatcher.CurrentDispatcher;
            return (DispatcherSequencer.Main, DispatcherSequencer.Current);
        });

        await Assert.That(captured.Main).IsSameReferenceAs(captured.Current);
        await Assert.That(static () => WpfDispatcherThreads.RunOnNewThread<DispatcherSequencer?>(static () => DispatcherSequencer.Main))
            .ThrowsExactly<InvalidOperationException>();
    }

    /// <summary>Without an application dispatcher there is nothing to bind, and nothing is cached.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task BindMainReturnsNullWithoutAnApplicationDispatcher()
    {
        DispatcherSequencer? slot = null;
        await Assert.That(DispatcherSequencer.BindMain(ref slot, null)).IsNull();
        await Assert.That(slot).IsNull();
    }

    /// <summary>The first application dispatcher bound stays bound.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task BindMainKeepsTheFirstBinding()
    {
        var first = await WpfDispatcherThreads.RunOnNewThread(static () => Dispatcher.CurrentDispatcher);
        var second = await WpfDispatcherThreads.RunOnNewThread(static () => Dispatcher.CurrentDispatcher);
        DispatcherSequencer? slot = null;

        var bound = DispatcherSequencer.BindMain(ref slot, first);
        var rebound = DispatcherSequencer.BindMain(ref slot, second);

        await Assert.That(bound).IsNotNull();
        await Assert.That(bound!.Dispatcher).IsSameReferenceAs(first);
        await Assert.That(slot).IsSameReferenceAs(bound);
        await Assert.That(rebound).IsSameReferenceAs(bound);
    }

    /// <summary>The calling thread owns the sequencer exactly when it owns the dispatcher.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task CheckAccessFollowsTheDispatcher()
    {
        // Read the local answer before any await: the continuation may resume on another thread.
        var localAccess = new DispatcherSequencer(Dispatcher.CurrentDispatcher).CheckAccess();
        var remote = await WpfDispatcherThreads.RunOnNewThread(static () => new DispatcherSequencer(Dispatcher.CurrentDispatcher));

        await Assert.That(localAccess).IsTrue();
        await Assert.That(remote.CheckAccess()).IsFalse();
    }

    /// <summary>The per-dispatcher lookup rejects a missing dispatcher.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForRejectsNullDispatcher() =>
        await Assert.That(static () => DispatcherSequencer.For(null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>Gives the calling thread a dispatcher, then reads <see cref="DispatcherSequencer.Current"/> twice.</summary>
    /// <returns>The thread's dispatcher and both reads.</returns>
    private static (Dispatcher Dispatcher, DispatcherSequencer Sequencer, DispatcherSequencer Repeat) CaptureCurrent() =>
        (Dispatcher.CurrentDispatcher, DispatcherSequencer.Current, DispatcherSequencer.Current);
}
