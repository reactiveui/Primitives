// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests disposal posted to a synchronization context.</summary>
public class ContextBoundDisposableTests
{
    /// <summary>The most disposals one generated run makes.</summary>
    private const int MaxDisposals = 6;

    /// <summary>A null context or resource is rejected.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConstructorRejectsNullArguments()
    {
        await Assert.That(static () => new ContextBoundDisposable(null!, EmptyDisposable.Instance)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(static () => new ContextBoundDisposable(new SynchronizationContext(), null!)).ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>Disposal posts once to the context, which then disposes the resource.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DisposePostsTheResourceDisposalOnce()
    {
        QueuedSynchronizationContext context = new();
        CountingDisposable resource = new();
        ContextBoundDisposable disposable = new(context, resource);
        await Assert.That(disposable.Context).IsSameReferenceAs(context);

        disposable.Dispose();
        disposable.Dispose();
        await Assert.That(disposable.IsDisposed).IsTrue();
        await Assert.That(resource.DisposeCount).IsEqualTo(0);
        await Assert.That(context.PendingCount).IsEqualTo(1);

        context.RunAll();
        await Assert.That(resource.DisposeCount).IsEqualTo(1);
    }

    /// <summary>
    /// For any number of disposals, with the context drained after any of them, the resource is disposed exactly once
    /// if the disposable was disposed at all, and only on the context.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AnyDisposalsDisposeTheResourceOnceOnTheContext() =>
        await Assert.That(static () => Gen.Bool.Array[0, MaxDisposals].Sample(static drainAfter =>
        {
            QueuedSynchronizationContext context = new();
            CountingDisposable resource = new();
            ContextBoundDisposable disposable = new(context, resource);
            foreach (var drain in drainAfter)
            {
                disposable.Dispose();
                if (resource.DisposeCount != 0 && context.PendingCount != 0)
                {
                    return false;
                }

                if (drain)
                {
                    context.RunAll();
                }
            }

            context.RunAll();
            return resource.DisposeCount == (drainAfter.Length == 0 ? 0 : 1) && disposable.IsDisposed == (drainAfter.Length != 0);
        })).ThrowsNothing();
}
