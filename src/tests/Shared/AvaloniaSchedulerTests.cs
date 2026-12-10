// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_TESTS
using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using Avalonia.Threading;
using ReactiveUI.Primitives.Reactive.Concurrency;
using TUnit.Assertions.Enums;
namespace ReactiveUI.Primitives.Avalonia.Reactive.Tests;
#else
using Avalonia.Threading;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;
using TUnit.Assertions.Enums;
namespace ReactiveUI.Primitives.Avalonia.Tests;
#endif

/// <summary>Tests of <see cref="AvaloniaScheduler"/> that the plain and System.Reactive flavours share.</summary>
public sealed partial class AvaloniaSchedulerTests
{
    /// <summary>The second value in an ordered batch.</summary>
    private const int SecondValue = 2;

    /// <summary>Public constructors reject a missing dispatcher.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ConstructorRejectsNullDispatcher()
    {
        await Assert.That(static () => new AvaloniaScheduler(null!)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(static () => new AvaloniaScheduler(null!, DispatcherPriority.Normal))
            .ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>The per-dispatcher lookup rejects a missing dispatcher.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForRejectsNullDispatcher() =>
        await Assert.That(static () => AvaloniaScheduler.For(null!)).ThrowsExactly<ArgumentNullException>();

    /// <summary>The lookup returns the shared scheduler for its dispatcher and one cached scheduler for any other.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ForCachesOneSchedulerPerDispatcher()
    {
        var shared = AvaloniaScheduler.Instance;
        AvaloniaScheduler? other = null;
        var ownedOnItsThread = false;
        Thread thread = new(() =>
        {
            other = AvaloniaScheduler.For(Dispatcher.CurrentDispatcher);
            ownedOnItsThread = other.CheckAccess();
        });
        thread.Start();
        thread.Join();

        await Assert.That(AvaloniaScheduler.For(shared.Dispatcher)).IsSameReferenceAs(shared);
        await Assert.That(other).IsNotSameReferenceAs(shared);
        await Assert.That(AvaloniaScheduler.For(other!.Dispatcher)).IsSameReferenceAs(other);
        await Assert.That(other.Priority).IsEqualTo(DispatcherPriority.Background);
        await Assert.That(ownedOnItsThread).IsTrue();
        await Assert.That(other.CheckAccess()).IsFalse();
    }

    /// <summary>Constructors and the singleton retain the selected dispatcher and priority.</summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task ConstructorsAndSingletonPreserveDispatcherAndPriority()
    {
        var dispatcher = Dispatcher.UIThread;
        AvaloniaScheduler defaults = new(dispatcher);
        AvaloniaScheduler selected = new(dispatcher, DispatcherPriority.Normal);
        await Assert.That(defaults.Dispatcher).IsSameReferenceAs(dispatcher);
        await Assert.That(defaults.Priority).IsEqualTo(DispatcherPriority.Background);
        await Assert.That(selected.Dispatcher).IsSameReferenceAs(dispatcher);
        await Assert.That(selected.Priority).IsEqualTo(DispatcherPriority.Normal);
        await Assert.That(AvaloniaScheduler.Instance.Dispatcher).IsSameReferenceAs(dispatcher);
        await Assert.That(AvaloniaScheduler.Instance.Priority).IsEqualTo(DispatcherPriority.Background);
    }
}
